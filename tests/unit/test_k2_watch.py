"""The integrity job's look at the batches handed to the Rust worker
(`core/k2_watch.py`), without a database: its names, what it files, and how
the job carries it — into the 09:00 digest, never onto a page.

What it finds in the journal is `tests/integration/test_k2_watch.py`. Each
test names the mutation it kills.
"""
from __future__ import annotations

import asyncio
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

from core import data_quality, k2_executor, k2_watch
from core.alerting import REGISTRY, Kind
from core.data_quality import DigestSection, IntegrityIssue, Severity, build_digest

SOMETHING = k2_watch.Facts(waiting=(("categories", 1, 7, 4320), ("stocks", 1, 9, 12)),
                           refused=(("products", 2, 8),), untrimmed=3)
UNREAD = k2_watch.Facts(unread="OSError: down")


# ─── The names ──────────────────────────────────────────────────────────────

def test_it_files_only_its_own_conditions_and_all_of_them():
    """Kills: a finding the registry never heard of, or a condition nothing
    files."""
    filed = [*k2_watch.judge(SOMETHING), *k2_watch.judge(UNREAD)]
    assert {i.check_name for i in filed} == set(k2_watch.CONDITIONS)
    assert all(i.severity is Severity.WARN and k2_watch.is_watch_finding(i) for i in filed)
    assert k2_watch.judge(k2_watch.Facts()) == []


def test_each_is_a_registered_condition_with_words_and_a_lever_of_its_own():
    levers = [data_quality.remediation_for([name]) for name in k2_watch.CONDITIONS]
    for name in k2_watch.CONDITIONS:
        assert REGISTRY[name].kind is Kind.CONDITION, name
        assert data_quality.HUMAN_CHECK_NAMES[name] == k2_watch.HUMAN_NAMES[name]
    assert [data_quality.DEFAULT_REMEDIATION] not in levers
    assert len({line for lines in levers for line in lines}) == len(k2_watch.CONDITIONS)


def test_what_waits_and_what_was_refused_go_by_the_hand_overs_names():
    """The digest's line and the alert are about one thing. Kills: a second
    name for either, which the registry would clear apart."""
    assert k2_watch.CONDITIONS[:2] == (k2_executor.WAITS_CONDITION,
                                       k2_executor.REFUSED_CONDITION)


# ─── The read ───────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_a_postgres_that_cannot_be_asked_is_a_fact_not_a_raise():
    """Kills: an exception out of the read, which loses the integrity run
    beside it, and facts that read as a journal that is well."""
    with patch("core.pg.get_pool", new=AsyncMock(side_effect=OSError("down " * 200))):
        facts = await k2_watch.read_facts()
    assert facts.unread is not None and facts.unread.startswith("OSError: down")
    assert len(facts.unread) <= 300
    assert [i.check_name for i in k2_watch.judge(facts)] == [k2_watch.UNWATCHED]


# ─── The integrity job ──────────────────────────────────────────────────────

@pytest.fixture
def job(monkeypatch):
    """The integrity job with its journal a list, its other Postgres reads
    refused and every other judge blind: the watch's findings beside theirs."""
    from core import analytics_captures as captures
    from core import pg_chain_invariants as chains
    from core import pg_warehouse_dq as twins
    from core.scheduler import BackgroundScheduler
    from tests.journal_fake import install_journal

    journal = install_journal(monkeypatch)
    scheduler = BackgroundScheduler()
    paged = AsyncMock(return_value=True)
    monkeypatch.setattr(scheduler, "_send_dq_alert_throttled", paged)
    refused = AsyncMock(side_effect=RuntimeError("no store in this test"))
    with ExitStack() as stack:
        for target in ("core.pg_inventory_write.read_snapshot_calendar",
                       "core.pg_chain_watermarks.read_values_and_stamps",
                       "core.pg_frozen_metadata.frozen_sync_rows"):
            stack.enter_context(patch(target, refused))
        stack.enter_context(patch("core.alerting.resolve_group", AsyncMock(return_value=0)))
        for module, blind in ((twins, twins.Facts.blind("test")),
                              (chains, chains.Facts.blind((), "test")),
                              (captures, captures.Facts(unwatched="test"))):
            stack.enter_context(patch.object(module, "read_facts",
                                             AsyncMock(return_value=blind)))
        yield scheduler, journal, paged


def _run(scheduler, facts, scan=()):
    with patch.object(k2_watch, "read_facts", AsyncMock(return_value=facts)), \
            patch("core.data_quality.check_internal_integrity", return_value=list(scan)):
        return asyncio.run(scheduler._run_dq_integrity())


def test_the_job_files_what_the_watch_finds_and_pages_nobody(job):
    """Kills: the watch not asked by the job, one finding filed for all the
    landings, or a page sent for a batch the hand-over alerts about itself."""
    scheduler, journal, paged = job
    result = _run(scheduler, SOMETHING)
    filed = {(i["check_name"], i["table_name"], i["severity"], i["count"])
             for i in journal.issues(result["run_id"])
             if i["check_name"] in k2_watch.CONDITIONS}
    assert filed == {
        ("rust_k2_live_waits", "categories", "WARN", 1),
        ("rust_k2_live_waits", "stocks", "WARN", 1),
        ("rust_k2_live_refused", "products", "WARN", 2),
        ("k2_journal_untrimmed", "meta.k2_journal", "WARN", 3)}
    paged.assert_not_awaited()


def test_a_page_for_something_else_leaves_them_out(job):
    """A CRITICAL standing through three runs is one page to the Gate, and a
    batch that waits in one of them and not in the next must not make it a new
    one, nor stand in its text. Kills: the page built from all the run filed."""
    scheduler, _, paged = job
    critical = IntegrityIssue(check_name="freshness_orders", table_name="orders",
                              severity=Severity.CRITICAL, count=1, description="x")
    runs = (k2_watch.Facts(), SOMETHING, UNREAD)
    for facts in runs:
        _run(scheduler, facts, scan=[critical])
    assert paged.await_count == len(runs)
    assert len({call.args[2] for call in paged.await_args_list}) == 1
    for call in paged.await_args_list:
        assert call.kwargs["conditions"] == ["freshness_orders"]
        assert not [name for name in k2_watch.CONDITIONS
                    if name in call.args[1] or name in str(call.kwargs["evidence"])]


MORNING = datetime(2026, 12, 23, 7, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize("name, told", [
    (k2_watch.REFUSED, True), (k2_watch.WAITS, True), (k2_watch.UNWATCHED, True),
    (k2_watch.UNTRIMMED, False)])
def test_yesterdays_count_does_not_hide_todays_batches(name, told):
    """Kills: a landing refused today at the count another had yesterday, read
    as "=" by a digest that then sends nothing. A journal nobody trimmed is a
    standing problem like any other, and waits its week."""
    def filed(landing):
        return [{"check_name": name, "table_name": landing, "severity": "WARN", "count": 1}]

    digest = build_digest([DigestSection(
        layer="integrity", run={"status": "WARN", "started_at": "2026-12-23T05:00:00"},
        issues=filed("categories"), previous_issues=filed("products"), age_hours=2.0)],
        now=MORNING, last_sent_at=MORNING - timedelta(days=1))
    assert (digest is not None) == told
