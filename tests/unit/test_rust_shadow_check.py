"""The nightly judge of the Rust worker's ClickHouse copy (core/ch_rust_shadow.py),
without stores.

What is decided here is decided by pure functions over a snapshot, so each
rule is held on its own: which copy a night reads, when a copy and Postgres
are comparable, what a difference is, what waits for the next attempt, and
when a night is journalled. The harness (tests/integration/test_rust_k1_ch_sync.py)
runs the same judge against a real Postgres and ClickHouse.
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List

import pytest

from core import ch_rust_shadow as shadow
from core.ch_rust_shadow import (
    GOLD_SHIP, GOLD_STAMP, HISTORY_SHIP, LIVE_SIDE, PREFIX, SHADOW_SIDE, SILVER_SHIP,
    SILVER_STAMP, Snapshot, State, Verdict,
)
from core.data_quality import Severity
from core.pg_gold import GOLD_COLUMNS

T0 = datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc)


def _at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def _states(**ok: float) -> Dict[str, State]:
    """`silver=-60, rust_silver=10, …` → state rows stamped at those minutes.
    `py_*` are the live copy's rows, whoever ships it."""
    names = {
        "silver": SILVER_STAMP, "gold": GOLD_STAMP,
        "py_silver": SILVER_SHIP, "py_gold": GOLD_SHIP, "py_history": HISTORY_SHIP,
        "rust_silver": PREFIX + SILVER_SHIP, "rust_gold": PREFIX + GOLD_SHIP,
        "rust_history": PREFIX + HISTORY_SHIP,
    }
    return {names[k]: State(_at(v)) for k, v in ok.items()}


ALL_FRESH = dict(silver=-60, gold=-59, py_silver=10, py_gold=10.1, py_history=10.2,
                 rust_silver=20, rust_gold=20.1, rust_history=20.2)


def _silver(n: int = 3, bump: int = 0) -> List[tuple]:
    return [(i, 1, 4, Decimal("100.00") + bump * (i == 2)) for i in range(1, n + 1)]


def _gold_cell(day: date, revenue: str, source=None) -> tuple:
    values: Dict[str, Any] = dict(
        date=day, sales_type="retail", source_id=source, revenue=Decimal(revenue),
        orders_count=1, unique_customers=1, new_customers=1, returning_customers=0,
        returns_count=0, returns_revenue=Decimal("0"), avg_order_value=Decimal(revenue))
    return tuple(values[c] for c in GOLD_COLUMNS)


GOLD = [_gold_cell(date(2026, 11, 27), "100.00"), _gold_cell(date(2026, 11, 27), "100.00", 4)]


def _snap(states=None, silver=None, gold=None, buckets=None, cut=None, switch=None):
    states = _states(**ALL_FRESH) if states is None else states
    return Snapshot(now=_at(30), states=states, switch=switch,
                    silver=_silver() if silver is None else silver,
                    gold=GOLD if gold is None else gold,
                    history_cut=cut if cut is not None else _at(15),
                    history_buckets={0: 10, 1: 5} if buckets is None else buckets)


# ─── Which jobs the shadow covers ───────────────────────────────────────────

@pytest.mark.parametrize("value, expected", [
    ("ch_sync", True), (" ch_sync ", True), ("other,ch_sync", True),
    ("other , ch_sync ,", True), ("", False), ("CH_SYNC", False),
    ("ch_sync:shadow", False), ("ch_syncs", False),
])
def test_the_shadow_is_on_exactly_when_the_worker_would_run_it(monkeypatch, value, expected):
    monkeypatch.setenv(shadow.SHADOW_ENV, value)
    assert shadow.shadow_configured() is expected


def test_unset_is_off(monkeypatch):
    monkeypatch.delenv(shadow.SHADOW_ENV, raising=False)
    assert shadow.shadow_configured() is False


# ─── Which copy a night reads ───────────────────────────────────────────────

@pytest.mark.parametrize("switch, side", [
    ("rust", LIVE_SIDE), (None, SHADOW_SIDE), ("python", SHADOW_SIDE), ("", SHADOW_SIDE),
    ("Rust", SHADOW_SIDE), ("RUST", SHADOW_SIDE), ("rust ", SHADOW_SIDE), (" rust", SHADOW_SIDE),
])
def test_the_switch_names_the_copy_byte_for_byte(switch, side):
    """The worker runs `ch_sync` for exactly `rust` (`job_lease.executor_of`),
    so the live copy is its own for exactly that, and the night reads it."""
    assert shadow.side_of(switch) is side
    assert _snap(switch=switch).side is side


def test_each_copy_lives_under_its_own_names():
    assert [LIVE_SIDE.state(s) for s in shadow.SHIPS] == list(shadow.SHIPS)
    assert [SHADOW_SIDE.state(s) for s in shadow.SHIPS] == [PREFIX + s for s in shadow.SHIPS]
    assert LIVE_SIDE.table("silver.orders") == "silver.orders"
    assert SHADOW_SIDE.table("silver.orders") == "silver.orders_rust"


def test_every_name_a_night_files_is_a_condition_of_its_copy():
    """Each copy's findings are conditions of their own: a difference in the
    live copy is never read as the shadow's, nor resolved by a night on it."""
    assert len(set(shadow.CONDITIONS)) == len(shadow.CONDITIONS) == 13
    assert all(n.startswith("rust_shadow_") for n in SHADOW_SIDE.conditions)
    assert all(n.startswith("rust_live_") for n in LIVE_SIDE.conditions)
    assert not set(SHADOW_SIDE.conditions) & set(LIVE_SIDE.conditions)
    assert set(shadow.DIFFERS) <= set(shadow.CONDITIONS)
    assert {LIVE_SIDE.silver_differs, LIVE_SIDE.gold_differs,
            LIVE_SIDE.history_differs} <= set(shadow.DIFFERS)


def test_every_condition_reads_in_words_in_the_digest():
    from core.data_quality import HUMAN_CHECK_NAMES

    assert [n for n in shadow.CONDITIONS if n not in HUMAN_CHECK_NAMES] == []


# ─── When two copies are comparable ─────────────────────────────────────────

def test_a_ship_past_the_margin_after_the_stamp_read_that_silver():
    assert shadow.comparable(_at(0), _at(5.01))
    assert not shadow.comparable(_at(0), _at(5))
    assert not shadow.comparable(_at(10), _at(9))
    assert not shadow.comparable(None, _at(10))
    assert not shadow.comparable(_at(0), None)


def test_the_archive_is_cut_a_margin_before_the_shadows_ship():
    assert shadow.history_cut(_states(rust_history=20)) == _at(15)
    assert shadow.history_cut({}) is None


def test_the_live_archive_is_cut_a_margin_before_the_live_ship():
    states = _states(py_history=20, rust_history=40)
    assert shadow.history_cut(states, side=LIVE_SIDE) == _at(15)
    assert shadow.history_cut(states) == _at(35)
    assert shadow.history_cut(_states(rust_history=40), side=LIVE_SIDE) is None


# ─── Silver and Gold against Postgres ───────────────────────────────────────

def test_an_equal_silver_compares_whatever_the_stamps():
    """The shadow equals Postgres: right, however long before the latest
    stamp it shipped — the hourly heartbeat moves the stamp, not the rows."""
    states = _states(**{**ALL_FRESH, "silver": 25, "gold": 25.1})
    verdict = Verdict()
    assert shadow.judge_silver_and_gold(_snap(states=states), _silver(), GOLD, verdict) is True
    assert verdict.compared == ["silver", "gold"]
    assert verdict.issues == [] and verdict.unwatched == []


def test_a_difference_shipped_after_the_stamp_is_the_shadows():
    verdict = Verdict()
    assert shadow.judge_silver_and_gold(_snap(), _silver(bump=1), GOLD, verdict) is False
    [issue] = verdict.issues
    assert issue.check_name == "rust_shadow_silver_differs"
    assert issue.severity == Severity.WARN
    assert issue.sample_ids == (2,)
    assert "0 lost, 0 invented, 1 changed" in issue.description
    assert verdict.compared == ["silver"] and verdict.differs


def test_a_difference_shipped_before_the_stamp_waits():
    states = _states(**{**ALL_FRESH, "silver": 18, "gold": 18.5})
    verdict = Verdict()
    assert shadow.judge_silver_and_gold(_snap(states=states), _silver(bump=1), GOLD,
                                        verdict) is False
    assert verdict.issues == [] and verdict.compared == []
    assert verdict.unwatched and verdict.unwatched[0].startswith("Silver:")


def test_lost_and_invented_rows_are_differences():
    verdict = Verdict()
    shadow.judge_silver_and_gold(_snap(), _silver(n=2) + [(9, 1, 4, Decimal("1"))], GOLD,
                                 verdict)
    [issue] = verdict.issues
    assert issue.sample_ids == (3, 9)
    assert "1 lost, 1 invented, 0 changed" in issue.description


def test_gold_compares_only_when_both_sides_derived_it_from_their_silver():
    # The shadow's Gold is older than its last Silver ship.
    verdict = Verdict()
    states = _states(**{**ALL_FRESH, "rust_gold": 19})
    assert shadow.judge_silver_and_gold(_snap(states=states), _silver(), GOLD, verdict)
    assert verdict.compared == ["silver"]
    assert any(r.startswith("Gold:") for r in verdict.unwatched)
    # Postgres' Gold is older than its Silver.
    verdict = Verdict()
    states = _states(**{**ALL_FRESH, "gold": -61})
    shadow.judge_silver_and_gold(_snap(states=states), _silver(), GOLD, verdict)
    assert verdict.compared == ["silver"]
    assert any("older than its Silver" in r for r in verdict.unwatched)


def test_a_gold_that_differs_is_one_warn():
    verdict = Verdict()
    other = [_gold_cell(date(2026, 11, 27), "101.00"), GOLD[1]]
    shadow.judge_silver_and_gold(_snap(), _silver(), other, verdict)
    assert verdict.compared == ["silver", "gold"]
    [issue] = verdict.issues
    assert issue.check_name == "rust_shadow_gold_differs"
    assert issue.severity == Severity.WARN
    assert issue.sample_ids == (20261127,)


def test_a_kopeck_on_the_average_is_not_a_difference_against_postgres():
    verdict = Verdict()
    cell = list(GOLD[0])
    cell[GOLD_COLUMNS.index("avg_order_value")] = Decimal("100.01")
    shadow.judge_silver_and_gold(_snap(), _silver(), [tuple(cell), GOLD[1]], verdict)
    assert verdict.issues == []


# ─── The live copy against Postgres, once the worker runs ch_sync ───────────

def test_an_equal_live_copy_compares_clean():
    verdict = Verdict(side=LIVE_SIDE)
    snap = _snap(switch="rust")
    assert shadow.judge_silver_and_gold(snap, _silver(), GOLD, verdict, side=LIVE_SIDE)
    shadow.judge_history(snap, {0: 10, 1: 5}, verdict, side=LIVE_SIDE)
    assert verdict.compared == ["silver", "gold", "archive"]
    assert verdict.issues == [] and verdict.unwatched == []


def test_a_live_difference_is_named_as_the_live_copys():
    verdict = Verdict(side=LIVE_SIDE)
    assert shadow.judge_silver_and_gold(_snap(switch="rust"), _silver(bump=1), GOLD, verdict,
                                        side=LIVE_SIDE) is False
    [issue] = verdict.issues
    assert (issue.check_name, issue.table_name) == ("rust_live_silver_differs", "silver.orders")
    assert issue.severity == Severity.WARN and issue.sample_ids == (2,)
    assert issue.description.startswith("the live copy's Silver differs from Postgres'")
    assert "0 lost, 0 invented, 1 changed" in issue.description
    assert verdict.compared == ["silver"] and verdict.differs


def test_each_copy_is_held_to_its_own_ship():
    """Silver rebuilt at 12: the live copy, shipped at 10, may be of the
    Silver before and waits; the shadow, shipped at 20, read this one and
    differs. A shadow's ship never vouches for the live copy."""
    states = _states(**{**ALL_FRESH, "silver": 12, "gold": 12.5})
    live, of_shadow = Verdict(side=LIVE_SIDE), Verdict()
    shadow.judge_silver_and_gold(_snap(states=states, switch="rust"), _silver(bump=1), GOLD,
                                 live, side=LIVE_SIDE)
    shadow.judge_silver_and_gold(_snap(states=states), _silver(bump=1), GOLD, of_shadow)
    assert live.issues == [] and live.compared == []
    assert live.unwatched[0].startswith("Silver:")
    assert "the live copy last shipped" in live.unwatched[0]
    assert [i.check_name for i in of_shadow.issues] == ["rust_shadow_silver_differs"]


def test_a_live_gold_that_differs_is_named_as_the_live_copys():
    verdict = Verdict(side=LIVE_SIDE)
    other = [_gold_cell(date(2026, 11, 27), "101.00"), GOLD[1]]
    shadow.judge_silver_and_gold(_snap(switch="rust"), _silver(), other, verdict,
                                 side=LIVE_SIDE)
    assert verdict.compared == ["silver", "gold"]
    [issue] = verdict.issues
    assert (issue.check_name, issue.table_name) == ("rust_live_gold_differs",
                                                    "gold.daily_revenue")
    assert issue.sample_ids == (20261127,)
    assert issue.description.startswith("the live copy's Gold differs from Postgres'")


def test_the_live_gold_waits_for_the_live_copys_own_gold():
    states = _states(**{**ALL_FRESH, "py_gold": 9})
    verdict = Verdict(side=LIVE_SIDE)
    shadow.judge_silver_and_gold(_snap(states=states, switch="rust"), _silver(), GOLD, verdict,
                                 side=LIVE_SIDE)
    assert verdict.compared == ["silver"]
    assert any(r.startswith("Gold: the live copy's last Gold") for r in verdict.unwatched)


def test_a_short_live_bucket_is_named_as_the_live_copys():
    verdict = Verdict(side=LIVE_SIDE)
    shadow.judge_history(_snap(switch="rust"), {0: 9, 1: 5}, verdict, side=LIVE_SIDE)
    [issue] = verdict.issues
    assert (issue.check_name, issue.table_name) == ("rust_live_history_differs",
                                                    shadow.history_tables()[0])
    assert issue.sample_ids == (0,)
    assert "the live copy holds 14 version(s)" in issue.description


def test_a_live_archive_never_shipped_waits():
    verdict = Verdict(side=LIVE_SIDE)
    snap = _snap(switch="rust")
    snap.history_cut, snap.history_buckets = None, None
    shadow.judge_history(snap, {}, verdict, side=LIVE_SIDE)
    assert verdict.compared == [] and verdict.unwatched == [
        "archive: the live copy has never shipped it"]


# ─── The archive against Postgres ───────────────────────────────────────────

def test_equal_buckets_compare_clean():
    verdict = Verdict()
    shadow.judge_history(_snap(), {0: 10, 1: 5}, verdict)
    assert verdict.compared == ["archive"] and verdict.issues == []


def test_a_short_bucket_is_a_difference():
    verdict = Verdict()
    shadow.judge_history(_snap(), {0: 9, 1: 5, 4: 1}, verdict)
    [issue] = verdict.issues
    assert issue.check_name == "rust_shadow_history_differs"
    assert issue.sample_ids == (0, 4)
    assert "holds 15 version(s)" in issue.description and "Postgres 15" in issue.description


def test_an_archive_never_shipped_waits():
    verdict = Verdict()
    snap = _snap()
    snap.history_cut, snap.history_buckets = None, None
    shadow.judge_history(snap, {}, verdict)
    assert verdict.compared == [] and verdict.unwatched


# ─── A copy's own state rows ────────────────────────────────────────────────

def test_a_shadow_with_no_rows_is_stale():
    [issue] = shadow.liveness({}, _at(30))
    assert issue.check_name == "rust_shadow_stale" and issue.count == 3


def test_a_fresh_shadow_says_nothing():
    assert shadow.liveness(_states(**ALL_FRESH), _at(30)) == []


def test_an_old_or_failing_shadow_says_so():
    states = _states(**ALL_FRESH)
    states[PREFIX + GOLD_SHIP] = State(_at(-200), failures=2, last_error="Code: 497.\nmore")
    found = {i.check_name: i for i in shadow.liveness(states, _at(30))}
    assert set(found) == {"rust_shadow_stale", "rust_shadow_failing"}
    assert "3.8 h ago" in found["rust_shadow_stale"].description
    assert "Code: 497." in found["rust_shadow_failing"].description
    assert "more" not in found["rust_shadow_failing"].description


def test_the_live_copys_rows_are_its_own():
    """The live copy is judged by `clickhouse.*`, the shadow by its prefixed
    rows: a fresh one says nothing about the other."""
    live_only = _states(py_silver=10, py_gold=10, py_history=10)
    assert shadow.liveness(live_only, _at(30), side=LIVE_SIDE) == []
    [issue] = shadow.liveness(live_only, _at(30))
    assert issue.check_name == "rust_shadow_stale"

    [issue] = shadow.liveness({}, _at(30), side=LIVE_SIDE)
    assert (issue.check_name, issue.table_name, issue.count) == ("rust_live_stale",
                                                                 "silver.orders", 3)
    assert "set ch_sync python" in issue.description

    states = _states(**ALL_FRESH)
    states[GOLD_SHIP] = State(_at(-200), failures=1, last_error="Code: 241.\nmore")
    found = {i.check_name: i for i in shadow.liveness(states, _at(30), side=LIVE_SIDE)}
    assert set(found) == {"rust_live_stale", "rust_live_failing"}
    assert "clickhouse.gold_daily_revenue last shipped 3.8 h ago" in \
        found["rust_live_stale"].description
    assert "Code: 241." in found["rust_live_failing"].description


# ─── ClickHouse's answers ───────────────────────────────────────────────────

def test_a_comparisons_answer_parses():
    assert shadow.parse_difference("2\t1\t[5,7,9]\n") == (2, 1, [5, 7, 9])
    assert shadow.parse_difference("0\t0\t[]\n") == (0, 0, [])


def test_the_comparison_counts_multiplicities_over_every_column():
    sql = shadow.difference_sql("t_a", "t_b", columns=("id", "x"), key="id",
                                where=" WHERE id < 9")
    assert "EXCEPT" not in sql
    assert "SELECT id, x, 1 AS side FROM t_a WHERE id < 9 UNION ALL " in sql
    assert "SELECT id, x, -1 AS side FROM t_b WHERE id < 9" in sql
    assert "GROUP BY id, x HAVING d != 0" in sql


def test_a_cut_is_written_as_clickhouse_reads_it():
    at = datetime(2026, 11, 28, 3, 2, 1, 456789, tzinfo=timezone(timedelta(hours=2)))
    assert shadow.ts_literal(at) == "toDateTime64('2026-11-28 01:02:01.456789', 6, 'UTC')"


def test_a_ship_during_the_reads_is_named():
    snap = _snap()
    stamps = {n: s.last_ok_at for n, s in snap.states.items()}
    assert shadow.moved_ships(snap, stamps) == []
    stamps[PREFIX + SILVER_SHIP] = _at(31)
    assert shadow.moved_ships(snap, stamps) == [PREFIX + SILVER_SHIP]


def test_a_live_ship_during_the_reads_is_named_and_the_shadows_is_not():
    snap = _snap(switch="rust")
    stamps = {n: s.last_ok_at for n, s in snap.states.items()}
    stamps[PREFIX + SILVER_SHIP] = _at(31)
    assert shadow.moved_ships(snap, stamps) == []
    stamps[SILVER_SHIP] = _at(31)
    assert shadow.moved_ships(snap, stamps) == [SILVER_SHIP]


# ─── One attempt: which copy, read and judged ───────────────────────────────

@pytest.mark.asyncio
@pytest.mark.parametrize("switch, listed, expected", [
    ("rust", "", "live"), ("rust", "ch_sync", "live"),
    (None, "ch_sync", "shadow"), ("python", "ch_sync", "shadow"),
    (None, "", "shadow"), ("Rust", "", "shadow"),
])
async def test_the_switch_picks_the_copy_whatever_is_listed(
        monkeypatch, switch, listed, expected):
    """`judge` reads the copy the switch names; whether a shadow is wanted is
    `run_nightly`'s question, so the harness can judge one directly."""
    snap = _snap(switch=switch)
    monkeypatch.setenv(shadow.SHADOW_ENV, listed)

    async def read_snapshot(*, margin=shadow.MARGIN):
        return snap

    async def judge_live(s, *, margin=shadow.MARGIN):
        return Verdict(side=LIVE_SIDE, compared=["live"])

    async def judge_shadow(s, *, margin=shadow.MARGIN):
        return Verdict(compared=["shadow"])

    monkeypatch.setattr(shadow, "read_snapshot", read_snapshot)
    monkeypatch.setattr(shadow, "judge_live", judge_live)
    monkeypatch.setattr(shadow, "judge_shadow", judge_shadow)
    verdict = await shadow.judge()
    assert verdict.skipped is None and verdict.compared == [expected]


@pytest.fixture
def live_reads(monkeypatch):
    """`judge_live` over a snapshot whose switch says rust, with ClickHouse's
    answers and the stamps read afterwards chosen by the test."""
    snap = _snap(switch="rust")
    state: Dict[str, Any] = {
        "copy": (_silver(), GOLD, {0: 10, 1: 5}), "asked": [],
        "stamps": {n: s.last_ok_at for n, s in snap.states.items()},
    }

    async def read_copy(side, cut):
        state["asked"].append((side, cut))
        if isinstance(state["copy"], Exception):
            raise state["copy"]
        return state["copy"]

    async def ship_stamps():
        return state["stamps"]

    monkeypatch.setattr(shadow, "read_copy", read_copy)
    monkeypatch.setattr(shadow, "ship_stamps", ship_stamps)
    return snap, state


@pytest.mark.asyncio
async def test_the_live_copy_is_read_under_its_own_names_and_compared(live_reads):
    snap, state = live_reads
    verdict = await shadow.judge_live(snap)
    assert state["asked"] == [(LIVE_SIDE, snap.history_cut)]
    assert verdict.side is LIVE_SIDE and verdict.skipped is None
    assert verdict.compared == ["silver", "gold", "archive"]
    assert verdict.issues == [] and verdict.unwatched == []


@pytest.mark.asyncio
async def test_a_wrong_live_copy_is_one_night_of_live_findings(live_reads):
    snap, state = live_reads
    state["copy"] = (_silver(), [_gold_cell(date(2026, 11, 27), "99.00"), GOLD[1]],
                     {0: 10, 1: 4})
    verdict = await shadow.judge_live(snap)
    assert sorted(i.check_name for i in verdict.issues) == [
        "rust_live_gold_differs", "rust_live_history_differs"]
    assert verdict.differs and shadow.should_journal(verdict, final=False)


@pytest.mark.asyncio
async def test_a_live_copy_that_cannot_be_read_waits(live_reads):
    snap, state = live_reads
    state["copy"] = ConnectionError("ClickHouse is down")
    verdict = await shadow.judge_live(snap)
    assert verdict.side is LIVE_SIDE and verdict.compared == []
    assert verdict.unwatched == ["the live copy could not be read: ConnectionError: "
                                 "ClickHouse is down"]


@pytest.mark.asyncio
async def test_a_live_ship_while_reading_waits_for_the_next_attempt(live_reads):
    snap, state = live_reads
    state["copy"] = (_silver(bump=1), GOLD, {0: 10, 1: 5})
    state["stamps"] = {**state["stamps"], SILVER_SHIP: _at(31)}
    verdict = await shadow.judge_live(snap)
    assert verdict.side is LIVE_SIDE and verdict.issues == [] and verdict.compared == []
    assert verdict.unwatched == [f"{SILVER_SHIP} shipped while the copies were read: the "
                                 f"next attempt compares"]


# ─── The night ──────────────────────────────────────────────────────────────

def test_kyiv_midnight_is_the_local_day():
    # 00:30 UTC on the 28th is 02:30 in Kyiv (UTC+2 in November).
    assert shadow.kyiv_midnight(datetime(2026, 11, 28, 0, 30, tzinfo=timezone.utc)) == \
        datetime(2026, 11, 27, 22, 0, tzinfo=timezone.utc)


def test_when_a_night_is_journalled():
    complete = Verdict(compared=["silver", "gold", "archive"])
    partial = Verdict(compared=["silver", "archive"], unwatched=["Gold: …"])
    differs = Verdict(compared=["silver"], issues=[shadow._issue(
        check_name="rust_shadow_silver_differs", table="t", count=1, description="x")])
    live_differs = Verdict(side=LIVE_SIDE, compared=["silver"], issues=[shadow._issue(
        check_name="rust_live_silver_differs", table="t", count=1, description="x")])
    stale_only = Verdict(issues=shadow.liveness({}, _at(30)), unwatched=["…"])
    assert shadow.should_journal(complete, final=False)
    assert not shadow.should_journal(partial, final=False)
    assert shadow.should_journal(partial, final=True)
    assert shadow.should_journal(differs, final=False)
    assert shadow.should_journal(live_differs, final=False)
    assert not shadow.should_journal(stale_only, final=False)


class _Journal:
    def __init__(self):
        self.runs: List[Dict[str, Any]] = []

    async def journal_run(self, **run):
        self.runs.append(run)
        return len(self.runs)


@pytest.fixture
def night(monkeypatch):
    """`run_nightly` with the shadow on, ClickHouse configured, the journal
    recorded, the switch saying python and the verdict chosen by the test."""
    from core import dq_journal

    monkeypatch.setenv(shadow.SHADOW_ENV, "ch_sync")
    monkeypatch.setenv("KS_CH_URL", "http://clickhouse.invalid:8123")
    journal = _Journal()
    monkeypatch.setattr(dq_journal, "journal_run", journal.journal_run)
    state: Dict[str, Any] = {"judged": False, "verdict": Verdict(), "worker": False,
                             "judge_calls": 0}

    async def judged_since(at):
        return state["judged"]

    async def judge(*, margin=shadow.MARGIN):
        state["judge_calls"] += 1
        if isinstance(state["verdict"], Exception):
            raise state["verdict"]
        return state["verdict"]

    async def worker_runs_ch_sync():
        if isinstance(state["worker"], Exception):
            raise state["worker"]
        return state["worker"]

    monkeypatch.setattr(shadow, "judged_since", judged_since)
    monkeypatch.setattr(shadow, "judge", judge)
    monkeypatch.setattr(shadow, "worker_runs_ch_sync", worker_runs_ch_sync)
    return journal, state


@pytest.mark.asyncio
async def test_off_without_the_shadow_or_the_worker(monkeypatch, night):
    journal, state = night
    monkeypatch.setenv(shadow.SHADOW_ENV, "")
    assert "skipped" in await shadow.run_nightly(final=True)
    assert journal.runs == [] and state["judge_calls"] == 0


@pytest.mark.asyncio
async def test_off_without_clickhouse(monkeypatch, night):
    journal, state = night
    monkeypatch.delenv("KS_CH_URL", raising=False)
    state["worker"] = True
    assert "skipped" in await shadow.run_nightly(final=True)
    assert journal.runs == []


@pytest.mark.asyncio
async def test_the_live_copy_is_judged_without_a_shadow(monkeypatch, night):
    """After the shadow is gone, KS_WORKER_SHADOW is empty and the switch
    still says rust: the night goes on, on the live copy."""
    journal, state = night
    monkeypatch.setenv(shadow.SHADOW_ENV, "")
    state["worker"] = True
    state["verdict"] = Verdict(side=LIVE_SIDE, compared=["silver", "gold", "archive"])
    result = await shadow.run_nightly(final=False)
    [run] = journal.runs
    assert run["layer"] == "rust_shadow"
    assert run["issues"] == [] and run["error_message"] is None
    assert result["copy"] == "live" and result["findings"] == []


@pytest.mark.asyncio
async def test_a_switch_back_to_python_with_no_shadow_journals_nothing(monkeypatch, night):
    """The switch said rust when the night asked, and python by the
    snapshot: the copy it names is a shadow nobody listed."""
    journal, state = night
    monkeypatch.setenv(shadow.SHADOW_ENV, "")
    state["worker"] = True
    state["verdict"] = Verdict(compared=["silver", "gold", "archive"])
    result = await shadow.run_nightly(final=True)
    assert result["skipped"].startswith(f"{shadow.SHADOW_ENV} does not list")
    assert journal.runs == [] and state["judge_calls"] == 1


@pytest.mark.asyncio
async def test_an_unreadable_switch_is_an_answer_not_a_raise(monkeypatch, night):
    journal, state = night
    monkeypatch.setenv(shadow.SHADOW_ENV, "")
    state["worker"] = RuntimeError("Postgres went away")
    assert await shadow.run_nightly(final=True) == {"error": "RuntimeError: Postgres went away"}
    assert journal.runs == [] and state["judge_calls"] == 0


@pytest.mark.asyncio
async def test_a_night_already_judged_stands_down(night):
    journal, state = night
    state["judged"] = True
    assert (await shadow.run_nightly(final=True))["skipped"].startswith("tonight's")
    assert journal.runs == []


@pytest.mark.asyncio
async def test_a_partial_attempt_waits_and_the_last_one_says_what_it_missed(night):
    journal, state = night
    state["verdict"] = Verdict(compared=["silver", "archive"], unwatched=["Gold: x"])
    assert "pending" in await shadow.run_nightly(final=False)
    assert journal.runs == []

    result = await shadow.run_nightly(final=True)
    [run] = journal.runs
    assert run["layer"] == "rust_shadow"
    assert [i.check_name for i in run["issues"]] == ["rust_shadow_unwatched"]
    assert run["issues"][0].severity == Severity.WARN
    assert run["error_message"] is None  # it compared Silver and the archive
    assert result["findings"] == ["rust_shadow_unwatched"] and result["copy"] == "shadow"


@pytest.mark.asyncio
async def test_the_last_attempt_names_what_the_live_copy_missed(night):
    journal, state = night
    state["worker"] = True
    state["verdict"] = Verdict(side=LIVE_SIDE, compared=["silver", "archive"],
                               unwatched=["Gold: x"])
    pending = await shadow.run_nightly(final=False)
    assert pending["copy"] == "live" and pending["pending"] == ["Gold: x"]

    result = await shadow.run_nightly(final=True)
    [run] = journal.runs
    [issue] = run["issues"]
    assert (issue.check_name, issue.table_name) == ("rust_live_unwatched", "silver.orders")
    assert "the Rust worker's live copy: Gold: x" in issue.description
    assert "the morning check ships its own" in issue.description
    assert result["findings"] == ["rust_live_unwatched"] and result["copy"] == "live"


@pytest.mark.asyncio
async def test_a_night_that_compared_nothing_moves_no_age(night):
    journal, state = night
    state["verdict"] = Verdict(issues=shadow.liveness({}, _at(30)),
                               unwatched=["the shadow could not be read: x"])
    await shadow.run_nightly(final=True)
    [run] = journal.runs
    assert run["error_message"].startswith("compared nothing")
    assert {i.check_name for i in run["issues"]} == {"rust_shadow_stale", "rust_shadow_unwatched"}


@pytest.mark.asyncio
async def test_a_difference_is_journalled_at_once(night):
    journal, state = night
    state["verdict"] = Verdict(compared=["silver"], unwatched=["Gold: waits"], issues=[
        shadow._issue(check_name="rust_shadow_silver_differs", table="silver.orders_rust",
                      count=2, description="x")])
    await shadow.run_nightly(final=False)
    [run] = journal.runs
    assert [i.check_name for i in run["issues"]] == [
        "rust_shadow_silver_differs", "rust_shadow_unwatched"]


@pytest.mark.asyncio
async def test_a_clean_night_journals_no_findings(night):
    journal, state = night
    state["verdict"] = Verdict(compared=["silver", "gold", "live silver", "live gold",
                                         "archive", "live archive"])
    await shadow.run_nightly(final=False)
    [run] = journal.runs
    assert run["issues"] == [] and run["error_message"] is None


@pytest.mark.asyncio
async def test_a_verdict_with_nothing_to_judge_journals_nothing(night):
    journal, state = night
    state["verdict"] = Verdict(skipped="executor:ch_sync is not rust and nothing is listed")
    assert "skipped" in await shadow.run_nightly(final=True)
    assert journal.runs == []


@pytest.mark.asyncio
async def test_a_failure_is_an_answer_not_a_raise(night):
    journal, state = night
    state["verdict"] = RuntimeError("Postgres went away")
    assert await shadow.run_nightly(final=True) == {"error": "RuntimeError: Postgres went away"}
    assert journal.runs == []


# ─── The digest reads the layer only where nights are judged ────────────────

@pytest.mark.asyncio
@pytest.mark.parametrize("listed, ch_url, worker, included", [
    ("ch_sync", "http://clickhouse.invalid:8123", False, True),
    ("", "http://clickhouse.invalid:8123", False, False),
    ("", "http://clickhouse.invalid:8123", True, True),
    ("", None, True, False),
    ("", "http://clickhouse.invalid:8123", RuntimeError("Postgres went away"), False),
])
async def test_the_digest_asks_for_the_layer_only_where_nights_are_judged(
        monkeypatch, listed, ch_url, worker, included):
    from core import dq_journal
    from core.scheduler import BackgroundScheduler

    monkeypatch.setenv(shadow.SHADOW_ENV, listed)
    if ch_url:
        monkeypatch.setenv("KS_CH_URL", ch_url)
    else:
        monkeypatch.delenv("KS_CH_URL", raising=False)

    async def worker_runs_ch_sync():
        if isinstance(worker, Exception):
            raise worker
        return worker

    monkeypatch.setattr(shadow, "worker_runs_ch_sync", worker_runs_ch_sync)
    asked: List[List[str]] = []

    async def digest_inputs(layers, now):
        asked.append(list(layers))
        return None, []

    monkeypatch.setattr(dq_journal, "digest_inputs", digest_inputs)
    await BackgroundScheduler()._run_dq_digest()
    assert (shadow.LAYER in asked[0]) is included


def test_the_digest_gives_the_layer_a_night_and_grace():
    from core.data_quality import DIGEST_MAX_AGE_HOURS

    assert DIGEST_MAX_AGE_HOURS[shadow.LAYER] == 30


# ─── The schedule ───────────────────────────────────────────────────────────

def test_the_job_is_registered_at_night():
    """01:20 to 04:20: twenty minutes clear of the 01:00 integrity check, and
    04:20, the last, exists once on both clock-change days (03:xx is skipped
    in March and repeated in October; the journal keeps a repeat quiet)."""
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.cron import CronTrigger

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    job = scheduler._scheduler.get_job("rust_shadow_check")
    assert job is not None
    assert isinstance(job.trigger, CronTrigger)
    fields = {f.name: str(f) for f in job.trigger.fields}
    assert (fields["hour"], fields["minute"]) == (shadow.ATTEMPT_HOURS, "20")
    assert shadow.FINAL_HOUR == 4
