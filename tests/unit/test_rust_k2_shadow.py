"""К2's shadow without services: the journal (core/k2_journal.py) and the
night's judge (core/rust_k2_shadow.py). The database's half, with the Rust
worker replaying, is tests/integration/test_rust_k2_shadow.py."""
from __future__ import annotations

import ast
import asyncio
import hashlib
import json
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from core import k2_journal
from core import rust_k2_shadow as shadow
from tests import migration_replay as replay

REPO = Path(__file__).resolve().parents[2]
CALL_SITES = ("core/store.py", "core/repositories/inventory.py",
              "core/repositories/expenses.py", "core/sync_service.py")


def _records(path: Path):
    for node in ast.walk(ast.parse(path.read_text())):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "record" and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "k2_journal"):
            yield node


# ─── The switch ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize("value, on", [
    ("", False), ("ch_sync", False), ("ch_sync,k2", True), (" k2 ", True),
    ("k22", False), ("ch_sync, k2", True)])
def test_k2_is_on_only_where_the_variable_lists_it(monkeypatch, value, on):
    monkeypatch.setenv("KS_WORKER_SHADOW", value)
    assert k2_journal.configured() is on
    assert shadow.configured() is on


# ─── The journal ────────────────────────────────────────────────────────────

def test_each_payload_once_by_the_hash_of_its_text_in_the_batchs_order():
    first, second = {"id": 1, "name": "Товар"}, {"id": 2}
    hashes, bodies = k2_journal.encode([first, second, first])
    assert hashes[0] == hashes[2] != hashes[1]
    assert set(bodies) == {hashes[0], hashes[1]}
    assert bodies[hashes[0]] == json.dumps(first)
    assert hashes[0] == hashlib.sha256(json.dumps(first).encode("utf-8")).digest()
    assert bodies[hashes[0]].isascii(), "a lone surrogate must survive UTF-8"


def test_a_float_is_its_shortest_text_and_nan_is_written_as_nan():
    """The worker reads the shortest text to the same double (float_roundtrip);
    NaN it refuses, as its harnesses name."""
    _, bodies = k2_journal.encode([{"p": 2.675}, {"p": float("nan")}])
    assert set(bodies.values()) == {'{"p": 2.675}', '{"p": NaN}'}


@pytest.mark.asyncio
async def test_off_the_journal_touches_nothing(monkeypatch):
    monkeypatch.delenv("KS_WORKER_SHADOW", raising=False)
    with patch("core.pg.get_pool", new=AsyncMock(side_effect=AssertionError("touched"))):
        assert await k2_journal.record("orders", [{"id": 1}]) is None


@pytest.mark.asyncio
async def test_a_batch_that_is_not_journalled_is_counted_and_never_raised(monkeypatch):
    monkeypatch.setenv("KS_WORKER_SHADOW", "k2")
    lost = AsyncMock()
    with patch.object(k2_journal, "_append",
                      new=AsyncMock(side_effect=k2_journal.Bound("5 batches wait"))), \
            patch.object(k2_journal, "_count_loss", new=lost):
        assert await k2_journal.record("stocks", [{"id": 1}]) is None
    lost.assert_awaited_once()
    landing, why = lost.await_args.args
    assert landing == "stocks" and why == "Bound: 5 batches wait"


@pytest.mark.asyncio
async def test_a_journal_that_hangs_costs_the_write_at_most_its_timeout(monkeypatch):
    monkeypatch.setenv("KS_WORKER_SHADOW", "k2")
    monkeypatch.setattr(k2_journal, "TIMEOUT_S", 0.05)

    async def hang(*_args, **_kwargs):
        await asyncio.sleep(10)

    lost = AsyncMock()
    with patch.object(k2_journal, "_append", new=hang), \
            patch.object(k2_journal, "_count_loss", new=lost):
        assert await asyncio.wait_for(k2_journal.record("orders", [{"id": 1}]), 2) is None
    assert lost.await_args.args[1] == "TimeoutError"


@pytest.mark.asyncio
async def test_a_name_that_is_no_landing_is_the_callers_bug(monkeypatch):
    monkeypatch.setenv("KS_WORKER_SHADOW", "k2")
    with pytest.raises(ValueError):
        await k2_journal.record("order", [])


def test_every_landing_is_journalled_at_exactly_one_writer_call():
    """The eight writers' calls, one each, by the worker's command name.
    Kills: a writer the journal misses (its shadow would lag the live table
    and the night find it every time), or a second call journalling a batch
    twice."""
    found = {}
    for site in CALL_SITES:
        for node in _records(REPO / site):
            found.setdefault(node.args[0].value, []).append(site)
    assert set(found) == set(k2_journal.LANDINGS)
    assert all(len(sites) == 1 for sites in found.values()), found


def test_nothing_else_journals():
    """Kills: a path journalling what the worker's port does not model."""
    stray = []
    for tree in ("core", "web", "bot", "scripts", "deploy"):
        for path in (REPO / tree).rglob("*.py"):
            if str(path.relative_to(REPO)) in CALL_SITES:
                continue
            if any(True for _ in _records(path)):
                stray.append(str(path.relative_to(REPO)))
    assert stray == []


def test_the_orders_carry_their_two_flags_and_the_buyers_the_answers():
    sync = REPO / "core/sync_service.py"
    calls = {node.args[0].value: node for node in _records(sync)}
    assert {k.arg for k in calls["orders"].keywords} == {"force_update", "skip_products"}
    assert ast.unparse(calls["buyers"].args[1]) == "answers"
    source = sync.read_text()
    assert "fetch_buyers_by_ids(\n                missing_ids, errors_out=fetch_errors, " \
           "raw_out=answers)" in source


# ─── The judge ──────────────────────────────────────────────────────────────

def test_the_pairs_are_every_shadow_of_the_revision():
    rev = replay.load(replay.VERSIONS / "0041_k2_shadow.py")
    assert {p.shadow for p in shadow.PAIRS} | {shadow.MOVEMENTS_SHADOW} == set(rev.SHADOWS)


def test_no_writes_clock_is_compared_and_every_key_is():
    for pair in shadow.PAIRS:
        assert not {"mirrored_at", "synced_at", "set_at", "recorded_at"} & set(pair.columns)
        assert set(pair.key) <= set(pair.columns), pair.live
    assert "id" not in shadow.MOVEMENT_COLUMNS
    assert "recorded_at" not in shadow.MOVEMENT_COLUMNS


def test_the_managers_statistics_are_left_to_their_own_writer():
    managers = next(p for p in shadow.PAIRS if p.live == shadow.MANAGERS)
    assert not {"first_order_date", "last_order_date", "order_count"} & set(managers.columns)


def test_only_the_managers_tables_leave_out_the_people_classified():
    for pair in shadow.PAIRS:
        sql = shadow.difference_sql(pair)
        assert ("$1" in sql) == (pair.live in (shadow.MANAGERS, shadow.CLASSIFICATIONS))
        assert f"FROM {pair.live} t" in sql and f"FROM {pair.shadow} t" in sql


def test_the_carried_rows_are_judged_each_by_its_own_clock():
    for pair in shadow.PAIRS:
        sql = shadow.difference_sql(pair)
        if pair.clock:
            assert f"table_name = '{pair.live}'" in sql
            assert f"table_name = 'rust_shadow.{pair.live}'" in sql
        else:
            assert "mirror_state" not in sql
    assert {p.live for p in shadow.PAIRS if p.clock} == {"bronze.categories", "bronze.products"}


def test_the_writers_held_are_scheduler_jobs():
    """Kills: a job renamed, and the night holding a lease no run takes."""
    source = (REPO / "core/scheduler.py").read_text()
    for job in shadow.WRITERS:
        assert f'job_id="{job}"' in source, job


def test_the_seed_and_the_worker_name_one_key():
    replay_rs = (REPO / "rust/crates/ks-worker/src/k2_replay.rs").read_text()
    assert f'pub const SEED_KEY: &str = "{shadow.SEED_KEY}";' in replay_rs
    assert f'pub const NAME: &str = "{shadow.REPLAY_LEASE.split(":")[0]}";' in replay_rs
    assert shadow.REPLAY_LEASE == "k2:shadow"


def _night(**fields):
    night = shadow.Night(seed={"at": "2026-12-05T00:00:00+00:00", "movement_id": 1})
    for name, value in fields.items():
        setattr(night, name, value)
    return night


def test_a_night_files_only_the_modules_conditions():
    from core.data_quality import Severity

    night = _night(
        differences=[shadow.Difference("bronze.products", 1, 2, 3, ("7",), 10, 9)],
        movements={"live_rows": 4, "shadow_rows": 3, "only_live": 1, "only_shadow": 0,
                   "first": 4},
        lost={"failures_since_ok": 2, "last_error": "orders: TimeoutError"},
        unwatched=["the worker left 3 batches unreplayed after 240 s"],
        refused=[(11, "orders", '{"orders_error": "x"}')],
        live={"written": 40, "taken_back": 1, "refused": 2, "stood_aside": 5, "first": 12,
              "fallbacks_since_ok": 0, "last_error": None})
    issues = shadow.findings(night)
    assert {i.check_name for i in issues} == set(shadow.CONDITIONS)
    fell_back = next(i for i in issues if i.check_name == shadow.LIVE_FALLBACK)
    assert fell_back.count == 3, "the batches the worker should have written, not the others"
    for issue in issues:
        expected = Severity.INFO if issue.check_name == shadow.REFUSED else Severity.WARN
        assert issue.severity is expected, issue.check_name
    differs = next(i for i in issues if i.check_name == shadow.DIFFERS)
    assert differs.table_name == "bronze.products" and differs.count == 6


def test_a_clean_night_files_nothing():
    night = _night(compared=[p.live for p in shadow.PAIRS] + [shadow.MOVEMENTS],
                   movements={"live_rows": 4, "shadow_rows": 4, "only_live": 0,
                              "only_shadow": 0, "first": None},
                   lost={"failures_since_ok": 0, "last_error": None})
    assert night.complete and not night.differs
    assert shadow.findings(night) == []


def test_a_night_journals_when_complete_differing_or_last():
    waiting = _night(unwatched=["the leases of incremental_sync stayed held for 120 s"])
    assert not shadow.should_journal(waiting, final=False)
    assert shadow.should_journal(waiting, final=True)
    differing = _night(differences=[shadow.Difference("bronze.orders", 1, 0, 0, ("1",), 1, 1)])
    assert shadow.should_journal(differing, final=False)


def test_every_condition_is_registered_named_and_has_a_lever():
    from core.alerting import REGISTRY
    from core.data_quality import HUMAN_CHECK_NAMES, REMEDIATION

    levers = [prefix for prefix, _ in REMEDIATION]
    for name in shadow.CONDITIONS:
        assert name in REGISTRY
        assert HUMAN_CHECK_NAMES[name] == shadow.HUMAN_NAMES[name]
        assert any(name.startswith(prefix) and prefix.startswith("rust_k2") for prefix in levers)


def test_the_job_is_registered_at_night():
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.cron import CronTrigger

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    job = scheduler._scheduler.get_job("rust_k2_shadow_check")
    assert job is not None and isinstance(job.trigger, CronTrigger)
    fields = {f.name: str(f) for f in job.trigger.fields}
    assert (fields["hour"], fields["minute"]) == (shadow.ATTEMPT_HOURS, str(shadow.ATTEMPT_MINUTE))


@pytest.mark.asyncio
async def test_off_the_night_stands_down(monkeypatch):
    monkeypatch.delenv("KS_WORKER_SHADOW", raising=False)
    with patch.object(shadow, "_journal_holds_rows", new=AsyncMock(return_value=False)):
        result = await shadow.run_nightly()
    assert result == {"skipped": "KS_WORKER_SHADOW does not list k2"}


def test_a_switched_landing_is_skipped_and_the_night_is_whole_without_it():
    """Kills: a switched landing's stale shadow read as a difference, or a
    night that never completes once a landing is switched."""
    night = _night(switched=["expense-types", "stocks"])
    skipped = set(night.skipped())
    assert skipped == {"bronze.expense_types", "bronze.offer_stocks", shadow.MOVEMENTS}
    assert skipped.isdisjoint(night.expected())
    night.compared = list(night.expected())
    assert night.complete
    night.compared.append("bronze.expense_types")
    assert not night.complete


def test_every_landing_names_its_pairs_and_every_pair_has_a_landing():
    from core import k2_journal

    assert set(shadow.LANDING_TABLES) == set(k2_journal.LANDINGS)
    tables = [t for ts in shadow.LANDING_TABLES.values() for t in ts]
    assert sorted(tables) == sorted([p.live for p in shadow.PAIRS] + [shadow.MOVEMENTS])


def test_the_expected_live_refusals_are_not_named():
    night = _night(live={"written": 3, "taken_back": 0, "refused": 0, "stood_aside": 9,
                         "first": None, "fallbacks_since_ok": 0, "last_error": None})
    assert not [i for i in shadow.findings(night) if i.check_name == shadow.LIVE_FALLBACK]
