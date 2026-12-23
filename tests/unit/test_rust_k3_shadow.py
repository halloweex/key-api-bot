"""К3's nightly judge (core/rust_k3_shadow.py), without a database: what it
compares, when it calls the two sides comparable, what it files, and how it
is scheduled. The comparison itself runs against Postgres in CI's `k3` job
(`tests/integration/test_rust_k3_derive.py`)."""
from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from core import rust_k3_shadow as shadow
from tests import migration_replay as replay

REPO = Path(__file__).resolve().parents[2]
CONTRACT = json.loads((REPO / "rust" / "contract" / "derive.json").read_text())
NOW = datetime(2026, 12, 16, 1, 0, tzinfo=timezone.utc)
HIGH_WATER = NOW - timedelta(minutes=40)


@pytest.mark.parametrize("value, on", [
    (None, False), ("", False), ("k2", False), ("ch_sync,k2", False),
    ("derive", True), ("k2, derive", True), ("ch_sync,k2,derive", True),
])
def test_on_only_where_the_variable_lists_derive(monkeypatch, value, on):
    if value is None:
        monkeypatch.delenv("KS_WORKER_SHADOW", raising=False)
    else:
        monkeypatch.setenv("KS_WORKER_SHADOW", value)
    assert shadow.configured() is on


def test_the_pairs_are_the_contracts_and_the_revisions_shadows():
    """Each live table the derivation writes, beside the shadow the worker
    writes. Kills: a pair the worker does not write, or one left out."""
    from tests.rust_k3_derive_contract import SHADOW_TABLES

    revision = replay.load(replay.VERSIONS / "0049_k3_shadow.py")
    compared = {p.live: p.shadow for p in shadow.pairs(captures=True)}
    expected = {live: rust for live, rust in SHADOW_TABLES.items()
                if live != "meta.derivation_runs"}
    assert compared == expected == {
        live: rust for live, rust in revision.SHADOWS.items() if live != "meta.derivation_runs"}
    assert CONTRACT["shadow_tables"] == SHADOW_TABLES
    assert [p.name for p in shadow.pairs(captures=False)] == [
        "silver.orders", "gold.daily_revenue", "silver.order_utm"]


def test_every_written_column_is_compared():
    """Silver's, Gold's and the parse's own column lists; the verdict log's
    latest row but its id and clock. Kills: a column dropped from a
    comparison, which would let a port that gets it wrong pass."""
    from core.pg_gold import GOLD_COLUMNS
    from core.pg_silver import SILVER_COLUMNS
    from core.pg_utm_parse import UTM_COLUMNS, VERDICT_COLUMNS

    by_name = {p.name: p for p in shadow.pairs(captures=True)}
    assert by_name["silver.orders"].projection == (
        f"SELECT {', '.join(SILVER_COLUMNS)} FROM {{table}}")
    assert by_name["gold.daily_revenue"].projection == (
        f"SELECT {', '.join(GOLD_COLUMNS)} FROM {{table}}")
    utm = by_name["silver.order_utm"].projection
    for column in UTM_COLUMNS:
        assert f"u.{column}" in utm or column == "parsed_at", column
    assert "CASE WHEN o.updated_at IS NULL THEN NULL ELSE u.parsed_at END AS parsed_at" in utm
    verdicts = by_name["app.order_channel_verdicts"].projection
    for column in ("order_id", "rule_version", "change_kind", *VERDICT_COLUMNS, "row_hash"):
        assert f"v.{column}" in verdicts, column
    assert "v.known_from," not in verdicts and "v.id," not in verdicts
    assert "ORDER BY v.order_id, v.known_from DESC, v.id DESC" in verdicts


def test_the_comparison_reads_both_tables_both_ways_and_writes_nothing():
    for pair in shadow.pairs(captures=True):
        sql = shadow.difference_sql(pair)
        assert sql.count("EXCEPT ALL") == 2
        for table in (pair.live, pair.shadow):
            assert re.search(rf"FROM {re.escape(table)}(?![\w.])", sql), table
        for verb in ("INSERT", "UPDATE", "DELETE", "TRUNCATE"):
            assert not re.search(rf"\b{verb}\b", sql, re.I), verb


def test_the_state_rows_are_the_ones_the_worker_stamps():
    """The judge reads exactly the rows the worker and Python stamp. Kills: a
    name that drifted, which reads as a step that never succeeded."""
    rows = set()

    def walk(value, key=""):
        if isinstance(value, dict):
            for k, v in value.items():
                walk(v, k)
        elif key.endswith("state_row") and key != "heal_state_row":
            rows.add(value)

    walk(CONTRACT["targets"]["shadow"])
    rows.add(CONTRACT["seed"]["state_row"])
    assert set(shadow.SHADOW_STATES) == rows
    live = CONTRACT["targets"]["live"]
    assert shadow.UTM_STATE == live["utm"]["state_row"]
    assert shadow.CAPTURE_STATE == live["capture"]["state_row"]
    assert shadow.DERIVATION_LAYER == CONTRACT["layer"]
    assert shadow.SHADOW_RUNS == CONTRACT["shadow_tables"][shadow.LIVE_RUNS]


# ─── comparable or not ───────────────────────────────────────────────────────

def _run(seen=7, error=None, passed=True, high_water=HIGH_WATER, minutes_ago=30):
    started = NOW - timedelta(minutes=minutes_ago)
    return {"started_at": started, "ended_at": started + timedelta(seconds=5),
            "requested_seen": seen, "error": error, "validation_passed": passed,
            "high_water": high_water}


def _stamp(minutes_ago=29, failures=0, error=None, ok=True):
    return {"last_ok_at": NOW - timedelta(minutes=minutes_ago) if ok else None,
            "failures_since_ok": failures, "last_error": error}


def _state(**changes):
    stamps = {
        shadow.UTM_STATE: _stamp(29), shadow.CAPTURE_STATE: _stamp(28),
        shadow.STATE_PREFIX + shadow.UTM_STATE: _stamp(29),
        shadow.STATE_PREFIX + shadow.CAPTURE_STATE: _stamp(28),
        shadow.SEED_STATE: _stamp(600),
    }
    stamps.update(changes.pop("stamps", {}))
    values = {"requested": 7, "high_water": HIGH_WATER, "live_run": _run(),
              "shadow_run": _run(), "stamps": {k: v for k, v in stamps.items() if v}}
    values.update(changes)
    return shadow.State(**values)


ALL = shadow.pairs(captures=True)


def test_both_sides_current_are_comparable_everywhere():
    assert shadow.readiness(_state(), ALL) == {p.name: None for p in ALL}


@pytest.mark.parametrize("state, said", [
    (_state(requested=8), "Python's last derivation saw signal 7, it stands at 8"),
    (_state(live_run=_run(seen=8), requested=8),
     "the shadow's last derivation saw signal 7, it stands at 8"),
    (_state(high_water=HIGH_WATER + timedelta(seconds=1)),
     "bronze.orders was written after Python's last derivation"),
    (_state(shadow_run=_run(error="boom")), "the shadow's last derivation failed"),
    (_state(live_run=_run(passed=False)), "Python's last derivation did not pass its validation"),
    (_state(shadow_run=None), "the shadow has not derived yet"),
])
def test_a_side_that_did_not_read_the_rows_as_they_stand_compares_nothing(state, said):
    """Kills: comparing two derivations of different rows, which would file a
    difference the port did not make."""
    assert shadow.readiness(state, ALL) == {p.name: said for p in ALL}


def test_a_shadow_never_seeded_compares_derived_tables_only():
    ready = shadow.readiness(_state(stamps={shadow.SEED_STATE: None}), ALL)
    assert ready["silver.orders"] is None and ready["gold.daily_revenue"] is None
    assert "never seeded" in ready["silver.order_utm"]
    assert ready["app.order_channel_verdicts"] == ready["silver.order_utm"]


@pytest.mark.parametrize("stamps, utm, verdicts", [
    ({shadow.STATE_PREFIX + shadow.UTM_STATE: _stamp(31)},
     "the shadow has not run its UTM parse since its last derivation",
     "the shadow has not run its UTM parse since its last derivation"),
    ({shadow.UTM_STATE: _stamp(29, failures=1)}, "Python's last UTM parse failed",
     "Python's last UTM parse failed"),
    ({shadow.STATE_PREFIX + shadow.CAPTURE_STATE: _stamp(30)}, None,
     "the shadow has not run its verdict capture since its last parse"),
    ({shadow.CAPTURE_STATE: None}, None, "Python's verdict capture never succeeded"),
])
def test_the_parse_and_the_capture_must_follow_the_run(stamps, utm, verdicts):
    ready = shadow.readiness(_state(stamps=stamps), ALL)
    assert ready["silver.orders"] is None
    assert ready["silver.order_utm"] == utm
    assert ready["app.order_channel_verdicts"] == verdicts


def test_the_shadows_own_failures_are_named_whatever_is_comparable():
    state = _state(shadow_run=_run(error="silver.orders: lock timeout", minutes_ago=200),
                   stamps={shadow.SEED_STATE: _stamp(failures=2, error="seed: denied")})
    found = shadow.failing(state, NOW)
    assert found[0] == "the shadow's last derivation failed: silver.orders: lock timeout"
    assert "has not derived since" in found[1]
    assert found[2] == "rust_shadow.k3.seed: 2 failure(s) since its last success: seed: denied"
    assert shadow.failing(_state(), NOW) == []


# ─── what a night files ──────────────────────────────────────────────────────

def _night(**fields):
    night = shadow.Night(expected=[p.name for p in ALL], compared=[p.name for p in ALL],
                         differences=[shadow.Difference(p.name, 0, 0, 5, 5) for p in ALL])
    for name, value in fields.items():
        setattr(night, name, value)
    return night


def test_a_clean_night_files_nothing_and_is_whole():
    night = _night()
    assert shadow.findings(night) == []
    assert night.complete and not night.differs
    assert shadow.should_journal(night, final=False)


def test_a_night_files_only_the_modules_conditions():
    night = _night(differences=[shadow.Difference("silver.order_utm", 2, 1, 9, 8, (4, 5))],
                   unwatched=["app.order_channel_verdicts: not yet"], failing=["boom"],
                   reclassified=3)
    issues = shadow.findings(night)
    # The fourth is the live run's: `live_findings` files it, tested on a
    # Postgres (tests/integration/test_rust_k3_live.py).
    assert {i.check_name for i in issues} == set(shadow.CONDITIONS) - {shadow.LIVE_DIFFERS}
    differs = next(i for i in issues if i.check_name == shadow.DIFFERS)
    assert (differs.table_name, differs.count, differs.sample_ids) == (
        "silver.order_utm", 3, (4, 5))
    assert "python -m core.rust_k3_shadow reseed" in differs.description
    assert all(i.severity.name == "WARN" for i in issues)


def test_a_night_journals_when_complete_differing_or_last():
    partial = _night(compared=["silver.orders"], unwatched=["x"])
    assert not shadow.should_journal(partial, final=False)
    assert shadow.should_journal(partial, final=True)
    differing = _night(compared=["silver.orders"],
                       differences=[shadow.Difference("silver.orders", 1, 0, 1, 1, (1,))])
    assert shadow.should_journal(differing, final=False)


def test_every_condition_is_registered_named_and_has_a_lever():
    from core.alerting import REGISTRY
    from core.data_quality import HUMAN_CHECK_NAMES, REMEDIATION

    levers = [prefix for prefix, _ in REMEDIATION]
    for name in shadow.CONDITIONS:
        assert name in REGISTRY
        assert HUMAN_CHECK_NAMES[name] == shadow.HUMAN_NAMES[name]
        assert any(name.startswith(prefix) and prefix.startswith("rust_k3") for prefix in levers)


def test_the_job_is_registered_at_night():
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.cron import CronTrigger

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    job = scheduler._scheduler.get_job("rust_k3_shadow_check")
    assert job is not None and isinstance(job.trigger, CronTrigger)
    fields = {f.name: str(f) for f in job.trigger.fields}
    assert (fields["hour"], fields["minute"]) == (shadow.ATTEMPT_HOURS, str(shadow.ATTEMPT_MINUTE))


@pytest.fixture(autouse=True)
def pythons_job():
    """The switch as it is until a person hands the job to the worker."""
    with patch.object(shadow, "switched_at", new=AsyncMock(return_value=None)) as switched:
        yield switched


@pytest.mark.parametrize("dsn, switched, listed, journals", [
    ("", NOW, "", False), ("dsn", None, "", False), ("dsn", NOW, "", True),
    ("dsn", None, "derive", True), ("dsn", OSError("gone"), "", False),
    ("dsn", OSError("gone"), "derive", True),
])
def test_the_digest_reads_the_layer_only_where_a_night_is_owed(
        monkeypatch, pythons_job, dsn, switched, listed, journals):
    """Kills: "no successful run" in every digest of a store nobody judges, a
    layer dropped from it once the worker runs the job, and a digest a
    Postgres that cannot be read takes down."""
    monkeypatch.setenv("KS_PG_DSN", dsn)
    monkeypatch.setenv("KS_WORKER_SHADOW", listed)
    pythons_job.side_effect = [switched]
    assert asyncio.run(shadow.journals_nightly()) is journals


def test_a_verdict_is_decided_again_column_by_column():
    """Every column the parse writes but its clock. Kills: a column nobody
    decides again, and an order whose verdict is right named among the wrong."""
    from core.pg_utm_parse import UTM_COLUMNS
    from core.utm_classify import utm_columns

    comment = "UTM: utm_source: fbads; utm_medium: cpc; utm_campaign: spring; _fbp: fb.1.2.3"
    names = UTM_COLUMNS[1:-1]
    right = {"manager_comment": comment, **dict(zip(names, utm_columns(comment)))}
    records = [{**right, "order_id": 1}] + [
        {**right, "order_id": 10 + i, name: "wrong"} for i, name in enumerate(names)]
    assert shadow.decided_otherwise(records) == {
        10 + i: (name,) for i, name in enumerate(names)}


@pytest.mark.asyncio
async def test_off_the_night_stands_down(monkeypatch):
    monkeypatch.delenv("KS_WORKER_SHADOW", raising=False)
    with patch.object(shadow, "_previous_run", new=AsyncMock()) as previous:
        result = await shadow.run_nightly()
    assert result == {"skipped": "KS_WORKER_SHADOW does not list derive"}
    previous.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_night_that_compared_nothing_is_journalled_as_failed(monkeypatch):
    monkeypatch.setenv("KS_WORKER_SHADOW", "derive")
    night = shadow.Night(expected=["silver.orders"], unwatched=["silver.orders: not yet"])
    with patch.object(shadow, "_previous_run", new=AsyncMock(return_value=None)), \
            patch.object(shadow, "judge", new=AsyncMock(return_value=night)), \
            patch("core.dq_journal.journal_run", new=AsyncMock(return_value=11)) as journal:
        result = await shadow.run_nightly(final=True)
    assert result["run_id"] == 11
    kwargs = journal.await_args.kwargs
    assert kwargs["layer"] == shadow.LAYER
    assert kwargs["error_message"] == "compared nothing: silver.orders: not yet"


@pytest.mark.asyncio
async def test_a_night_already_journalled_is_not_judged_again(monkeypatch):
    monkeypatch.setenv("KS_WORKER_SHADOW", "derive")
    with patch.object(shadow, "_previous_run", new=AsyncMock(return_value=NOW)), \
            patch.object(shadow, "judge", new=AsyncMock()) as judge:
        result = await shadow.run_nightly(now=NOW + timedelta(hours=1))
    assert result == {"skipped": "tonight's comparison is journalled"}
    judge.assert_not_awaited()
