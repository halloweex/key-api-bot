"""Which of KeyCRM's orders the hour's look judges, what it calls wrong and what it
remembers (`core/load_orders.py`), without a database.

An hour over a KeyCRM and a Postgres is `tests/integration/test_load_orders.py`;
the question and the wiring are `test_load_completeness.py` here. Each test names
the mutation it kills. Every order is invented.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict

import pytest

from core import load_orders as lo
from core.data_quality import Severity

NOW = datetime(2026, 12, 30, 10, 47, tzinfo=timezone.utc)
MINUTE, HOUR = timedelta(minutes=1), timedelta(hours=1)
# KeyCRM's own clock.
THERE = timezone(4 * HOUR)


def order(touched: timedelta = HOUR, **fields: Any) -> Dict[str, Any]:
    """An order last touched so long ago, stamped as KeyCRM stamps one."""
    stamp = (NOW - touched).astimezone(THERE).isoformat()
    return {"id": 1_900_000_001, "source_id": 1, "status_id": 12, "grand_total": 410.5,
            "ordered_at": stamp, "created_at": (NOW - 9 * HOUR).astimezone(THERE).isoformat(),
            "updated_at": stamp, "products": [], **fields}


@pytest.mark.parametrize("fields, held", [
    ({}, True),
    ({"source_id": 6}, False),
    ({"source_id": None}, False),
    ({"ordered_at": None}, False),
    ({"ordered_at": "someday"}, False),
    ({"grand_total": 10 ** 11}, False),
    ({"products": [{"quantity": 1, "price_sold": 10 ** 11}]}, False),
], ids=["ours", "another-source", "no-source", "no-date", "no-such-date",
        "a-total-too-long", "a-line-refused"])
def test_only_an_order_we_should_hold_is_judged(fields, held):
    """Kills: a source nobody syncs, an order without a date, and one the orders'
    chain refuses, each told as lost every hour for ever."""
    assert lo.ours(order(**fields)) is held


@pytest.mark.parametrize("fields, settled", [
    ({"touched": 15 * MINUTE}, True),
    ({"touched": 14 * MINUTE}, False),
    ({"touched": 9 * HOUR, "created_at": (NOW - MINUTE).isoformat()}, False),
    ({"updated_at": None}, True),
    ({"updated_at": "2026-12-30 10:46:00"}, False),
    ({"created_at": None, "updated_at": "soon"}, True),
], ids=["a-quarter", "less", "just-created", "never-updated", "no-offset-is-utc", "no-stamp"])
def test_the_loader_is_given_a_quarter_of_an_hour_by_the_orders_own_stamps(fields, settled):
    """The stamps are in KeyCRM's +04:00. Kills: the offset not read, which makes
    every order of the last four hours one of the future, and either stamp left
    out."""
    assert lo.settled(order(**fields), NOW) is settled


@pytest.mark.parametrize("stored, fields, why", [
    ({"status_id": 12, "grand_total": 410.5}, {}, None),
    (None, {}, "not in the table"),
    ({"status_id": 8, "grand_total": 410.5}, {}, "another status"),
    ({"status_id": 12, "grand_total": 410.49}, {}, "another total"),
    ({"status_id": 12, "grand_total": 410.51}, {"grand_total": 410.505}, None),
    ({"status_id": 0, "grand_total": 0}, {"status_id": None, "grand_total": None}, None),
    ({"status_id": 12, "grand_total": 410.5}, {"status_id": None, "status": {"id": 12}}, None),
], ids=["same", "missing", "status", "a-kopeck", "rounded-when-stored", "told-as-nothing",
        "status-nested"])
def test_an_order_is_held_to_its_status_and_its_total(stored, fields, why):
    """Kills: either not compared, a kopeck forgiven, and the store's own reading of
    an order taken for a difference."""
    assert lo.fault(order(**fields), stored) == why


def test_the_first_sight_is_remembered_and_the_second_pages():
    """Kills: a page at first sight, none at the second, and an order touched
    again meanwhile forgotten."""
    seen = lo.Look(9, {3: "not in the table", 5: "another status", 7: "another status"}, (4,))
    [wrong, noticed] = lo.findings(seen, frozenset({4, 5, 6}))
    assert (wrong.check_name, wrong.severity, wrong.count, wrong.sample_ids) == (
        lo.WRONG, Severity.CRITICAL, 1, (5,))
    assert wrong.description.endswith("another status: 1 (ids 5)")
    assert (noticed.check_name, noticed.severity, noticed.count, noticed.sample_ids) == (
        lo.NOTICED, Severity.INFO, 3, (3, 4, 7))
    assert "not in the table: 1 (ids 3)" in noticed.description
    assert "touched again, not judged yet: 1 (ids 4)" in noticed.description
    assert lo.findings(lo.Look(9), frozenset({5})) == []


def test_what_is_remembered_is_what_the_last_run_named_and_no_more_than_it_can():
    """Kills: the ids of another finding remembered, and an incident's hundreds
    asked for one by one."""
    issues = [{"check_name": name, "sample_ids": ids} for name, ids in (
        (lo.WRONG, [1]), (lo.NOTICED, [2, 3]), (lo.UNWATCHED, [4]))]
    assert lo._remembered({"issues": issues}) == {1, 2, 3}
    assert lo._remembered(None) == frozenset()
    many = lo.Look(99, dict.fromkeys(range(1, 100), "not in the table"))
    [noticed] = lo.findings(many, frozenset())
    assert (noticed.count, noticed.sample_ids) == (99, tuple(range(1, 21)))


def test_a_look_with_nothing_to_say_writes_a_row_when_one_is_due():
    """Nothing deletes from the journal. Kills: 24 rows a day of a check that is
    well, a finding never closed by the look after it, and a layer that looks
    dead."""
    def owed(age: timedelta = HOUR, count: int = 0, error=None) -> bool:
        return lo._row_owed({"started_at": (NOW - age).isoformat(), "error_message": error,
                             "integrity_issues_count": count}, NOW)

    assert not owed()
    assert owed(age=6 * HOUR) and owed(count=1) and owed(error="judged nothing")
    assert lo._row_owed(None, NOW)
