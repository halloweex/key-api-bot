"""What the two checks of the load ask KeyCRM, what the lists' check compares and
remembers (`core/load_completeness.py`), and how both are wired; no database.

A morning over a KeyCRM and a Postgres is `tests/integration/test_load_completeness.py`,
the hour's orders are `test_load_orders.py` beside each. Each test names the
mutation it kills. Every record is invented.
"""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict
from unittest.mock import AsyncMock, patch

import pytest

from core import data_quality, load_completeness as lc, load_orders as lo
from core.alerting import REGISTRY, Kind
from core.data_quality import DigestSection, Severity, build_digest
from core.load_completeness import Look, incomplete, noticed

ROOT = Path(__file__).resolve().parents[2]
ASKED = json.loads((ROOT / "rust/contract/load.json").read_text(encoding="utf-8"))["questions"]
LOOKED = datetime(2026, 12, 30, 4, 41, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)


# ─── What is asked ──────────────────────────────────────────────────────────

def test_the_lists_are_asked_for_as_the_loader_asks():
    """The check writes its questions down itself, or it would share the loader's
    mistakes. Here they are held to the loader's, which `rust/contract/load.json`
    records from its steps: a question changed there fails this until somebody
    has looked at the check. Kills: a path, a part or a list dropped on either
    side."""
    lists = {one["endpoint"]: dict(one["params"]) for one in ASKED.values()
             if "page_size" in one and one["endpoint"] != "order"}
    # The one known difference: `stock_breakdown` judges what this one brings.
    assert lists["offers/stocks"].pop("filter[details]") == "true"
    assert {one.path: dict(one.params) for one in lc.LISTINGS} == lists


def test_the_orders_are_asked_for_as_the_loader_asks():
    """Kills: a part of the order, or one of the two windows, dropped on either
    side."""
    assert [(ASKED[name]["endpoint"], dict(ASKED[name]["params"]))
            for name in ("orders_created", "orders_updated")] == [
        ("order", {"include": lo.INCLUDE, window: "{start}, {end}"}) for window in lo.WINDOWS]
    assert dict(ASKED["order"]["params"]) == {"include": lo.INCLUDE}


# ─── What is compared ───────────────────────────────────────────────────────

@pytest.mark.parametrize("theirs, ours, gone", [
    ({"id": 1, "name": "А"}, {"id": 1, "name": "Б"}, []),
    ({"id": 1, "custom_fields": []}, {"id": 1}, ["custom_fields"]),
    ({"offer": {"id": 1, "product": {"id": 2}}}, {"offer": {"id": 1}}, ["offer.product"]),
    ({"lines": [{"id": 1}, {"id": 2, "offer": {}}]}, {"lines": [{"id": 1}]}, ["lines.offer"]),
    ({"lines": [{"id": 1}]}, {"lines": [{"id": 2}, {"id": 3}], "more": 1}, []),
    ({"buyer": {"id": 1}, "tags": [1, 2]}, {"buyer": None, "tags": []}, []),
    ({"buyer": None, "tags": []}, {"buyer": {"id": 1}, "tags": [3]}, []),
])
def test_a_part_is_missing_when_its_key_is_and_never_for_a_value(theirs, ours, gone):
    """Kills: the nested parts not opened, a list read by its first record, and a
    value that moved, went null or emptied since the load taken for a loss."""
    assert lc.lacking(theirs, ours) == gone


# ─── What is remembered ─────────────────────────────────────────────────────

def seen(**fields: Any) -> Look:
    return Look(**{"name": "offers", "table": "bronze.offers", "said": "short", "count": 1,
                   "loaded_at": LOOKED + HOUR, **fields})


def last(**found: Any) -> Dict[str, Any]:
    """The last run, as the journal gives it: the ids of each finding."""
    return {"ended_at": LOOKED.isoformat(), "issues": [
        {"check_name": name, "sample_ids": list(ids)} for name, ids in found.items()]}


@pytest.mark.parametrize("before, now, sure", [
    (None, {}, False),
    (last(), {}, False),
    (last(load_noticed_stocks=()), {}, False),
    (last(load_noticed_offers=()), {}, True),
    (last(load_noticed_offers=()), {"loaded_at": LOOKED - HOUR}, False),
    (last(load_noticed_offers=(7,)), {"ids": (8,)}, False),
    (last(load_noticed_offers=(7, 8)), {"ids": (8, 9)}, True),
    (last(load_noticed_offers=(7,)), {}, True),
    (last(load_incomplete_offers=(7,)), {"ids": (8,), "loaded_at": LOOKED - HOUR}, True),
], ids=["no-run-yet", "nothing-seen-then", "another-lists", "a-later-list-too", "the-same-list",
        "other-records", "one-of-them-still", "none-named-now", "told-already"])
def test_a_difference_is_told_once_a_later_list_has_it_too(before, now, sure):
    """Kills: a record created between the load and the question told as a loss,
    the same list confirming itself, and a loss that never is told, or is told
    one morning and forgotten the next."""
    [found, _count] = lc.findings([seen(**now)], before)
    assert (found.check_name, found.severity) == (
        (incomplete("offers"), Severity.WARN) if sure else (noticed("offers"), Severity.INFO))


def test_what_was_not_judged_is_a_warning_and_never_counted_as_judged():
    """Kills: a list nobody could judge passed over in silence, or counted."""
    looks = [seen(count=0), Look("stocks", "bronze.offer_stocks", blind="no list"),
             Look("managers", "bronze.managers", blind="no answer")]
    [blind, compared] = lc.findings(looks, None)
    assert (blind.check_name, blind.severity, blind.count) == (lc.UNWATCHED, Severity.WARN, 2)
    assert blind.description == ("Not judged. bronze.offer_stocks: no list; "
                                 "bronze.managers: no answer")
    assert (compared.check_name, compared.severity, compared.count, compared.description) == (
        lc.COMPARED, Severity.INFO, 1, "short")


def test_an_error_is_told_by_its_class_and_never_in_its_words():
    """A driver's error may quote the row it stopped on. Kills: its text in the
    finding, the run's row or the log."""
    async def look() -> Look:
        raise ValueError("invalid input: '+380500000001'")

    assert asyncio.run(lc._guarded(("offers", "bronze.offers"), look())).blind == (
        f"ValueError in _guarded:{lc._guarded.__code__.co_firstlineno + 2}")


# ─── How it is told, and how both are wired ─────────────────────────────────

@pytest.mark.parametrize("module", [lc, lo], ids=lambda m: m.LAYER)
def test_each_finding_is_registered_with_words_and_a_lever_of_its_own(module):
    """Kills: a finding the registry, the digest or the reader never heard of."""
    for name in (*module.CONDITIONS, *module.EVENTS):
        assert REGISTRY[name].kind is (
            Kind.EVENT if name in module.EVENTS else Kind.CONDITION), name
        assert data_quality.HUMAN_CHECK_NAMES[name] == module.HUMAN_NAMES[name]
        assert data_quality.remediation_for([name]) != [data_quality.DEFAULT_REMEDIATION], name
    assert len(set(module.HUMAN_NAMES.values())) == len(module.CONDITIONS) + len(module.EVENTS)


@pytest.mark.parametrize("looks, before, told", [
    ([seen(count=0)], None, False),
    ([seen()], None, False),
    ([seen()], last(load_noticed_offers=()), True),
    ([seen(blind="x")], last(load_completeness_unwatched=()), True)],
    ids=["whole", "seen-once", "seen-twice", "blind-again"])
def test_the_digest_speaks_of_a_loss_and_of_blindness_never_of_the_rest(looks, before, told):
    """Kills: a line a day about a check that is well, a difference seen once
    waking anybody, and a list nobody can judge falling silent on its second
    morning."""
    def filed(issues):
        return [{"check_name": i.check_name, "table_name": i.table_name, "count": i.count,
                 "severity": i.severity.name} for i in issues]

    found = filed(lc.findings(looks, before))
    digest = build_digest([DigestSection(
        layer=lc.LAYER, run={"status": "PASS", "started_at": "2026-12-30T06:40:00"},
        issues=found, previous_issues=found if looks[0].blind else [], age_hours=0.3)],
        now=LOOKED + 2 * HOUR, last_sent_at=LOOKED - 22 * HOUR)
    assert (digest is not None) == told


def test_the_jobs_are_registered_at_minutes_of_their_own():
    """Both looks end before the 09:00 digest, two hours apart; the hour's comes
    when no other job starts by the clock. Kills: a job not registered, moved past
    the digest, or run without its module."""
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.cron import CronTrigger

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    times = {job.id: {f.name: str(f) for f in job.trigger.fields}
             for job in scheduler._scheduler.get_jobs() if isinstance(job.trigger, CronTrigger)}

    def at(job: str):
        fields = times[job]
        return fields["day"], fields["day_of_week"], fields["hour"], fields["minute"]

    assert at("load_completeness_check") == ("*", "*", "6,8", "40")
    assert at("dq_digest") == ("*", "*", "9", "0")
    assert at("load_orders_check") == ("*", "*", "*", "47")
    assert [job for job, one in times.items() if one["minute"] == "47"] == ["load_orders_check"]

    with patch.object(lc, "run_nightly", new=AsyncMock(return_value={"run_id": 1})) as morning:
        assert asyncio.run(scheduler._run_load_completeness_check()) == {"run_id": 1}
    morning.assert_awaited_once_with()


def test_the_layers_are_watched_by_the_digest_and_not_yet_by_the_canary():
    """There "never succeeded" pages, and both start with no run behind them.
    Kills: a page on the first day, and a check whose silence nobody says."""
    from bot import canary

    assert {name: data_quality.DIGEST_MAX_AGE_HOURS[name] for name in (lc.LAYER, lo.LAYER)} == {
        lc.LAYER: 30, lo.LAYER: 2 * lo.QUIET / HOUR}
    for module in (lc, lo):
        assert module.LAYER in data_quality.WATCHED_LAYERS
        assert module.UNWATCHED in data_quality.blindness_names()
        assert module.LAYER not in canary.DQ_MAX_AGE_S


def test_without_postgres_both_stand_down(monkeypatch):
    monkeypatch.delenv("KS_PG_DSN", raising=False)
    with patch("core.keycrm.KeyCRMClient", side_effect=AssertionError("asked")):
        assert asyncio.run(lc.run_nightly()) == {"skipped": "KS_PG_DSN is not set"}
        hour = asyncio.run(lo.run_hourly())
    assert (hour.issues, hour.result) == ([], {"skipped": "KS_PG_DSN is not set"})
    assert hour.error, "a look that never was settles nothing"


def test_a_page_past_the_end_is_not_a_whole_list():
    """KeyCRM counts records and hands over none. Kills: the empty page taken for
    a page with nothing missing, and an answer without its `total` for a list of
    none."""
    def crm(*answers: Dict[str, Any]) -> Any:
        return SimpleNamespace(_request=AsyncMock(side_effect=answers))

    listing = lc.LISTINGS[0]
    for answers, why in ((({"total": 60, "data": []}, {"total": 60, "data": []}), "is empty"),
                         (({"data": [{"id": 1}]},), "gives no total")):
        with pytest.raises(lc.Unjudged, match=why):
            asyncio.run(lc._asked(crm(*answers), listing))
    assert asyncio.run(lc._asked(crm({"total": 0, "data": []}, {"total": 0, "data": []}),
                                 listing)) == (0, 1, [])
