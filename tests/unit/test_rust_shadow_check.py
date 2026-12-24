"""The night's judge of ClickHouse's copy (`core/ch_rust_shadow.py`), without
stores.

What a night comes to is decided over one snapshot of Postgres and one read of
the copy, so each rule is held on its own: when the two are comparable, what a
difference is, what waits for the next attempt, what nobody could look at, and
when a night is journalled. What a night pages and holds is
`tests/unit/test_od08_clickhouse_required.py`; the same judge over a real
Postgres and ClickHouse is К1's harness
(`tests/integration/test_rust_k1_ch_sync.py`). Each test names the mutation it
kills.
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from core import ch_rust_shadow as night_judge
from core.ch_rust_shadow import (
    GOLD_SHIP, GOLD_STAMP, KYIV, SILVER_SHIP, SILVER_STAMP, State, Verdict,
)
from core.data_quality import Severity
from tests.helpers.ch_night import NOW, Night, cell, gold_day, orders
from tests.helpers.dq_journal_pg import pool  # noqa: F401
from tests.integration.pg_tab_seed import needs_postgres

UNWATCHED = "gold_values_unwatched"
PENDING = "ch_reconcile_pending"


@pytest.fixture
def night(monkeypatch):
    return Night().install(monkeypatch)


def _judged(night: Night, margin: timedelta = night_judge.MARGIN) -> Verdict:
    verdict = Verdict()
    night_judge.judge_copy(night.snapshot(), night.copy_silver, night.copy_gold, verdict,
                           margin)
    return verdict


def _names(issues):
    return [i.check_name for i in issues]


# ─── When a copy and Postgres are comparable ────────────────────────────────

def test_a_ship_past_the_margin_after_the_stamp_read_that_silver():
    """Kills: the margin counted as past it, and a stamp nobody wrote."""
    at = lambda minutes: NOW + timedelta(minutes=minutes)  # noqa: E731
    assert night_judge.comparable(at(0), at(5.01))
    assert not night_judge.comparable(at(0), at(5))
    assert not night_judge.comparable(at(10), at(9))
    assert not night_judge.comparable(None, at(10))
    assert not night_judge.comparable(at(0), None)


def test_an_equal_silver_compares_whatever_the_stamps():
    """The hourly heartbeat moves the stamp, not the rows: a copy equal to
    Postgres is right however long before the stamp it was shipped. Kills: the
    stamps asked before the rows, which would wait out every quiet night."""
    night = Night()
    night.written.update({SILVER_STAMP: -1, GOLD_STAMP: -0.9})
    verdict = _judged(night)
    assert verdict.compared == ["silver", "gold"] and verdict.complete
    assert verdict.issues == [] and verdict.reasons == []


# ─── A difference ───────────────────────────────────────────────────────────

def test_a_silver_shipped_after_the_stamp_that_differs_is_critical():
    """The copy read the Silver Postgres holds, so the difference is its own.
    Kills: a WARN, a name of the shadow's days, and samples that name nobody."""
    verdict = _judged(Night(copy_silver=orders(changed=2)))
    [issue] = verdict.issues
    assert (issue.check_name, issue.severity, issue.count, issue.sample_ids) == (
        "ch_silver_roundtrip", Severity.CRITICAL, 1, (2,))
    assert "0 lost, 0 invented, 1 changed" in issue.description
    assert verdict.differs


@pytest.mark.parametrize("copy, counted, who", [
    (orders(2), "1 lost, 0 invented", (3,)),
    (orders() + [(9, 1, 4, Decimal("1"))], "0 lost, 1 invented", (9,)),
    (orders(2) + [(9, 1, 4, Decimal("1"))], "1 lost, 1 invented", (3, 9)),
])
def test_lost_and_invented_orders_are_differences(copy, counted, who):
    """Each alone too. Kills: one direction of the comparison dropped."""
    [issue] = _judged(Night(copy_silver=copy)).issues
    assert issue.count == len(who) and issue.sample_ids == who
    assert f"{counted}, 0 changed" in issue.description


@pytest.mark.parametrize("stamp", [-24.9, -20, -10])
def test_a_silver_that_differs_may_be_of_the_silver_before(stamp):
    """Postgres rebuilt Silver after the ship or within the margin of it: the
    copy may be right about the Silver before. Nothing is compared, Gold
    neither, because ClickHouse derived it from that copy. Kills: an accusation
    every time an order moves in the hour, which would page every busy night."""
    night = Night(copy_silver=orders(changed=2), copy_gold=[cell("101.00"), cell(source=4)])
    night.written.update({SILVER_STAMP: stamp, GOLD_STAMP: stamp + 0.1})
    verdict = _judged(night)
    assert verdict.issues == [] and verdict.compared == []
    assert not verdict.complete and not verdict.differs
    [wait] = verdict.waits
    assert "may be of the Silver before" in wait and verdict.blind == []


@pytest.mark.parametrize("copy_gold, check, sample", [
    ([cell("101.00"), cell(source=4)], "ch_engines_gold_mismatch", 20261127),
    ([cell()], "ch_engines_gold_missing", 20261127),
    (gold_day() + [cell(day=date(2026, 11, 26))], "ch_engines_gold_extra", 20261126),
])
def test_two_golds_that_differ_are_critical_by_what_differs(copy_gold, check, sample):
    """Kills: one of the three left out, or a WARN."""
    verdict = _judged(Night(copy_gold=copy_gold))
    [issue] = verdict.issues
    assert (issue.check_name, issue.severity, issue.sample_ids) == (
        check, Severity.CRITICAL, (sample,))
    assert verdict.complete and verdict.differs


def test_a_kopeck_on_the_average_is_the_engines_division():
    """Kills: the one licensed difference refused, or another licensed."""
    off = {"avg_order_value": Decimal("100.01")}
    assert _judged(Night(copy_gold=[cell(**off), cell(source=4)])).issues == []
    more = {"avg_order_value": Decimal("100.02")}
    assert _names(_judged(Night(copy_gold=[cell(**more), cell(source=4)])).issues) == [
        "ch_engines_gold_mismatch"]


def test_gold_is_compared_beside_a_silver_that_differs():
    """Two findings from one night: which cells the wrong copy moved is what
    says how much it matters. Kills: Gold skipped once Silver is wrong."""
    verdict = _judged(Night(copy_silver=orders(changed=2),
                            copy_gold=[cell("101.00"), cell(source=4)]))
    assert _names(verdict.issues) == ["ch_silver_roundtrip", "ch_engines_gold_mismatch"]
    assert verdict.complete and verdict.reasons == []


# ─── What was not compared ──────────────────────────────────────────────────

@pytest.mark.parametrize("written, said", [
    ({GOLD_SHIP: -20.1}, "ClickHouse's last Gold"),
    ({GOLD_SHIP: None}, "ClickHouse's last Gold"),
    ({GOLD_STAMP: -60.1}, "older than its Silver"),
    ({GOLD_STAMP: None}, "older than its Silver"),
])
def test_gold_waits_until_each_side_derived_it_from_its_own_silver(written, said):
    """Kills: two Golds of two Silvers set against each other, which differ
    with nothing wrong."""
    night = Night(copy_gold=[cell("101.00"), cell(source=4)])
    night.written.update(written)
    verdict = _judged(night)
    assert verdict.compared == ["silver"] and verdict.issues == []
    [wait] = verdict.waits
    assert said in wait and verdict.blind == []


def test_two_empty_golds_compare_nothing():
    """Zero cells against zero cells agree perfectly. Kills: a night that
    checked nothing journalled as clean."""
    verdict = _judged(Night(gold=[], copy_gold=[]))
    assert verdict.compared == ["silver"] and verdict.issues == []
    [blind] = verdict.blind
    assert "empty" in blind and verdict.waits == []


def test_a_gold_comparison_that_raises_keeps_silvers_finding(monkeypatch):
    """L2-01's other half. Kills: the raise let through, which would lose the
    finding beside it."""
    def raises(*_args, **_kwargs):
        raise TypeError("'<' not supported")

    monkeypatch.setattr(night_judge, "compare_gold_cells", raises)
    verdict = _judged(Night(copy_silver=orders(changed=2)))
    assert _names(verdict.issues) == ["ch_silver_roundtrip"]
    assert verdict.compared == ["silver"]
    [blind] = verdict.blind
    assert "the comparison of Gold raised (TypeError" in blind


# ─── The worker's own state rows ────────────────────────────────────────────

def test_a_copy_shipped_within_the_hour_says_nothing():
    night = Night()
    assert night_judge.liveness(night.states(), "rust", NOW) == []


def test_a_copy_nobody_ships_is_stale_and_says_since_when():
    """Kills: an absent row read as fresh, and three hours counted from one
    ship alone."""
    [none] = night_judge.liveness({}, "rust", NOW)
    assert (none.check_name, none.severity, none.count) == (
        "rust_live_stale", Severity.WARN, 2)
    night = Night()
    night.written[GOLD_SHIP] = -200
    [old] = night_judge.liveness(night.states(), "rust", NOW)
    assert old.count == 1
    assert "clickhouse.gold_daily_revenue last shipped 3.3 h ago" in old.description
    assert "ks-rust-worker" in old.description


def test_ships_that_fail_say_the_errors_first_line():
    """Kills: a ClickHouse stack trace in the digest."""
    night = Night(failing={SILVER_SHIP: (2, "Code: 497. DB::Exception: no\nstack")})
    [issue] = night_judge.liveness(night.states(), "rust", NOW)
    assert (issue.check_name, issue.severity, issue.count) == (
        "rust_live_failing", Severity.WARN, 1)
    assert "2 failure(s)" in issue.description and "Code: 497." in issue.description
    assert "stack" not in issue.description


@pytest.mark.parametrize("switch", [None, "python", "Rust", "rust "])
def test_a_switch_that_stops_the_worker_is_named_with_its_lever(switch):
    """Exactly `rust` runs the worker's ship, and Python has none left. Kills:
    the advice to look at a worker that was told to do nothing."""
    [issue] = night_judge.liveness({}, switch, NOW)
    assert f"executor:ch_sync says {switch or 'nothing'}" in issue.description
    assert "Python has no ship left" in issue.description
    assert "set ch_sync rust" in issue.description


# ─── One attempt over the stores ────────────────────────────────────────────

@pytest.mark.asyncio
async def test_an_attempt_reads_postgres_before_the_copy(night):
    """The snapshot's stamps describe the copy only if the copy is read after
    it. Kills: the two reads swapped."""
    verdict = await night_judge.judge()
    assert night.reads == ["postgres", "clickhouse"]
    assert verdict.complete and verdict.issues == []


@pytest.mark.asyncio
async def test_without_an_address_nothing_is_read(night, monkeypatch):
    monkeypatch.delenv("KS_CH_URL")
    verdict = await night_judge.judge()
    assert verdict.blind == ["KS_CH_URL is not set"] and night.reads == []


@pytest.mark.asyncio
async def test_a_copy_that_cannot_be_read_is_blind_and_a_warn(night):
    """Kills: ClickHouse down read as «ask again later» and nothing more."""
    night.clickhouse = ConnectionError("refused")
    verdict = await night_judge.judge()
    assert verdict.blind == ["the copy could not be read (ConnectionError: refused)"]
    assert verdict.waits == [] and verdict.compared == []
    [issue] = verdict.issues
    assert (issue.check_name, issue.severity) == ("ch_silver_unreachable", Severity.WARN)


@pytest.mark.asyncio
@pytest.mark.parametrize("ship", [SILVER_SHIP, GOLD_SHIP])
async def test_a_ship_that_lands_while_the_copy_is_read_waits(night, ship):
    """The copy read may be the next one, and Postgres may have moved with it:
    a difference then is nobody's. Kills: the stamps not asked again, or one
    ship's alone."""
    night.copy_silver = orders(changed=2)
    night.written[GOLD_STAMP] = -59
    night.landing = {ship: 0.1}
    night.failing = {ship: (1, "Code: 241.")}
    verdict = await night_judge.judge()
    assert _names(verdict.issues) == ["rust_live_failing"]  # what the rows say still stands
    assert verdict.waits == [f"{ship} shipped while the copy was read"]
    assert not verdict.differs and verdict.compared == []


# ─── The night ──────────────────────────────────────────────────────────────

def test_kyiv_midnight_is_the_local_day():
    """23:15 UTC is already the next day in Kyiv. Kills: UTC's midnight, by
    which a night would have been judged the evening before."""
    assert night_judge.kyiv_midnight(NOW) == datetime(2026, 11, 27, 22, tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_a_clean_night_is_journalled_once_and_the_rest_stand_down(night):
    """Kills: a night journalled twice, or a clean one not at all."""
    attempt = await night_judge.run_nightly(now=NOW, final=False)
    [run] = night.journalled
    assert (run["layer"], run["issues"], run["error_message"]) == ("rust_shadow", [], None)
    assert run["started_at"] == NOW and run["discrepancies"] == []
    assert attempt.spoke and attempt.run_id == 1 and attempt.result["findings"] == []

    night.judged = True
    after = await night_judge.run_nightly(now=NOW, final=True)
    assert "journalled" in after.result["skipped"] and not after.spoke
    assert len(night.journalled) == 1


@pytest.mark.asyncio
async def test_a_difference_settles_the_night_at_once(night):
    """Kills: a wrong copy held back till the last attempt, half a night on."""
    night.copy_silver = orders(changed=2)
    attempt = await night_judge.run_nightly(now=NOW, final=False)
    assert night.names() == ["ch_silver_roundtrip"]
    assert night.journalled[0]["error_message"] is None
    assert attempt.spoke and attempt.result["findings"] == ["CRITICAL:ch_silver_roundtrip:1"]


@pytest.mark.asyncio
async def test_a_difference_beside_a_gold_not_compared_says_both(night):
    """Silver was judged, so the run has a verdict and no error; Gold was not,
    and that is said too, so its conditions are held. Kills: the Gold half of
    the night passing for compared."""
    night.copy_silver = orders(changed=2)
    night.written[GOLD_STAMP] = -61
    attempt = await night_judge.run_nightly(now=NOW, final=False)
    assert night.names() == ["ch_silver_roundtrip", UNWATCHED]
    assert attempt.error is None


@pytest.mark.asyncio
async def test_an_attempt_that_settles_nothing_says_nothing(night):
    """Kills: every attempt of a busy night journalled, which would end it."""
    night.written[GOLD_SHIP] = -21
    attempt = await night_judge.run_nightly(now=NOW, final=False)
    assert night.journalled == [] and not attempt.spoke
    assert attempt.result["compared"] == ["silver"]
    [reason] = attempt.result["pending"]
    assert "ClickHouse's last Gold" in reason


@pytest.mark.asyncio
@pytest.mark.parametrize("change, found, reason", [
    (dict(written={GOLD_SHIP: -21}), [UNWATCHED], "ClickHouse's last Gold"),
    (dict(clickhouse=ConnectionError("refused")), ["ch_silver_unreachable", UNWATCHED],
     "the copy could not be read"),
    (dict(gold=[], copy_gold=[]), [UNWATCHED], "both engines' Gold came back empty"),
    (dict(postgres=OSError("no route")), [UNWATCHED], "the comparison raised (OSError"),
    (dict(judged=OSError("no route")), [UNWATCHED], "whether tonight is judged already"),
])
async def test_the_last_attempt_says_what_the_night_did_not_compare(
        night, change, found, reason):
    """OD-08 (a), whatever the cause: a night nobody compared Gold is CRITICAL
    under one name, and its run carries an error, so it moves no age. Kills:
    any cause passed over in silence, or journalled as a success."""
    for name, value in change.items():
        if name == "written":
            night.written.update(value)
        else:
            setattr(night, name, value)
    attempt = await night_judge.run_nightly(now=NOW, final=True)
    [run] = night.journalled
    assert night.names() == found
    [issue] = [i for i in run["issues"] if i.check_name == UNWATCHED]
    assert issue.severity is Severity.CRITICAL and reason in issue.description
    assert run["error_message"].startswith("the copy was not compared: ")
    assert reason in run["error_message"] and attempt.error == run["error_message"]


@pytest.mark.asyncio
async def test_without_clickhouse_configured_the_last_attempt_says_so(night, monkeypatch):
    monkeypatch.delenv("KS_CH_URL")
    await night_judge.run_nightly(now=NOW, final=True)
    assert night.names() == [UNWATCHED]
    assert "KS_CH_URL is not set" in night.journalled[0]["error_message"]


@pytest.mark.asyncio
async def test_a_verdict_nobody_could_journal_still_speaks(night):
    """The scheduler pages from the attempt, not from the journal. Kills: a
    journal write that takes the page with it."""
    night.copy_silver = orders(changed=2)
    night.journal_down = OSError("no route")
    attempt = await night_judge.run_nightly(now=NOW, final=False)
    assert attempt.spoke and attempt.run_id is None
    assert _names(attempt.issues) == ["ch_silver_roundtrip"]


@pytest.mark.asyncio
async def test_a_host_without_postgres_is_not_a_broken_night(night, monkeypatch):
    """A developer's machine. Kills: a failed run a night there."""
    monkeypatch.delenv("KS_PG_DSN")
    attempt = await night_judge.run_nightly(now=NOW, final=True)
    assert attempt.result == {"skipped": "KS_PG_DSN is not set"}
    assert night.journalled == [] and night.reads == []


# ─── A run a person asked for ───────────────────────────────────────────────

@pytest.mark.asyncio
async def test_a_requested_run_judges_a_settled_night_again(night):
    """The alert's button sends them to the layer's latest run. Kills: «tonight
    is journalled already» as the answer to it."""
    night.judged = True
    attempt = await night_judge.run_nightly(now=NOW, requested=True)
    assert attempt.spoke and night.names() == []
    assert night.journalled[0]["error_message"] is None


@pytest.mark.asyncio
async def test_a_requested_run_that_only_came_too_soon_is_a_warn(night):
    """By day orders move: a copy not comparable yet is a wait, not a night
    nobody checked. Journalled with an error, so it moves no age and holds
    everything. Kills: the button paging the person who pressed it."""
    night.now = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    night.written[GOLD_SHIP] = -21
    attempt = await night_judge.run_nightly(now=night.now, requested=True)
    [run] = night.journalled
    [issue] = run["issues"]
    assert (issue.check_name, issue.severity) == (PENDING, Severity.WARN)
    assert run["error_message"] and attempt.error


@pytest.mark.asyncio
async def test_a_requested_run_that_could_not_look_pages(night):
    """Kills: ClickHouse still down answered with «wait for the next ship»."""
    night.clickhouse = ConnectionError("refused")
    await night_judge.run_nightly(now=NOW, requested=True)
    assert night.names() == ["ch_silver_unreachable", UNWATCHED]


# ─── When the job runs ──────────────────────────────────────────────────────

def _slots(day: date):
    """The job's registered firings on a Kyiv day."""
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    scheduler = BackgroundScheduler()
    scheduler._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    asyncio.run(scheduler._register_jobs())
    job = scheduler._scheduler.get_job("rust_shadow_check")
    # The process's own zone is Kyiv in production and UTC in CI.
    trigger = job.trigger
    trigger.timezone = KYIV
    fired = [trigger.get_next_fire_time(
        None, datetime(day.year, day.month, day.day, tzinfo=KYIV))]
    while fired[-1].date() == day:
        fired.append(trigger.get_next_fire_time(fired[-1], fired[-1]))
    return fired[:-1]


def test_the_night_is_twenty_four_slots_and_its_ends_are_the_named_ones():
    """The Gate's cadence and the last word are both reckoned from the named
    ends. Kills: the trigger moved without them."""
    fired = _slots(date(2026, 11, 28))
    assert len(fired) == 24
    assert fired[0].time() == night_judge.FIRST_ATTEMPT
    assert fired[-1].time() == night_judge.LAST_ATTEMPT
    assert {b - a for a, b in zip(fired, fired[1:])} == {timedelta(minutes=10)}


@pytest.mark.parametrize("day, slots", [
    (date(2026, 3, 29), 18),   # 03:xx does not exist
    (date(2026, 10, 25), 30),  # 03:xx comes twice
    (date(2026, 11, 28), 24),
])
def test_every_night_has_one_last_word(day, slots):
    """Both clock changes included: 04:55 exists once on each. Kills: a last
    slot in the hour that is skipped in March, which would leave that night
    with no last word."""
    fired = _slots(day)
    assert len(fired) == slots
    assert [f.time() for f in fired if night_judge.ends_the_night(f)] == [
        night_judge.LAST_ATTEMPT]


def test_a_last_slot_that_fires_late_still_ends_the_night_and_a_catch_up_does_not():
    """Judged by Kyiv's clock, from the UTC the process counts in. Kills: a
    catch-up at noon paged as a night nobody checked, with the whole next night
    still ahead of it, and the hour read as UTC, which no slot would ever be."""
    at = lambda h, m: datetime(  # noqa: E731
        2026, 11, 28, h, m, tzinfo=KYIV).astimezone(timezone.utc)
    assert night_judge.ends_the_night(at(4, 55)) and night_judge.ends_the_night(at(5, 40))
    assert not night_judge.ends_the_night(at(4, 45))
    assert not night_judge.ends_the_night(at(6, 0))
    assert not night_judge.ends_the_night(at(12, 0))


@pytest.mark.asyncio
@pytest.mark.parametrize("at, requested, journalled", [
    (datetime(2026, 11, 28, 4, 55, tzinfo=KYIV), False, True),
    (datetime(2026, 11, 28, 4, 45, tzinfo=KYIV), False, False),
    (datetime(2026, 11, 28, 12, 0, tzinfo=KYIV), False, False),
    (datetime(2026, 11, 28, 4, 55, tzinfo=KYIV), True, True),
])
async def test_the_clock_decides_the_last_word_and_never_for_a_person(
        night, at, requested, journalled):
    """A requested run at 04:55 is a person's, a WARN if it came too soon.
    Kills: `final` left to the caller, who does not know the hour."""
    night.now = at
    night.written[GOLD_SHIP] = -21
    await night_judge.run_nightly(now=at, requested=requested)
    assert bool(night.journalled) is journalled
    if journalled:
        assert night.names() == [PENDING if requested else UNWATCHED]


@needs_postgres
@pytest.mark.asyncio
async def test_only_a_verdict_settles_the_night(pool):  # noqa: F811
    """Asked of the journal itself: a run with an error compared nothing, so
    the night goes on; a verdict since midnight ends it, and yesterday's does
    not. Kills: the error not asked for, another layer's run counted."""
    from core import dq_journal

    midnight = night_judge.kyiv_midnight(NOW)

    async def journal(at, layer="rust_shadow", error=None):
        await dq_journal.journal_run(
            started_at=at, ended_at=at, as_of=at, window_start=at.date(),
            window_end=at.date(), layer=layer, issues=[], discrepancies=[],
            error_message=error)

    assert not await night_judge.judged_since(midnight)
    await journal(midnight - timedelta(minutes=1))
    await journal(midnight + timedelta(minutes=5), layer="mirror_landing")
    await journal(midnight + timedelta(hours=1, minutes=5), error="the copy was not compared")
    assert not await night_judge.judged_since(midnight)
    await journal(midnight + timedelta(hours=1, minutes=15))
    assert await night_judge.judged_since(midnight)


# ─── Who else reads the layer ───────────────────────────────────────────────

def test_the_layer_is_given_a_night_and_grace_everywhere():
    """27 h 50 min is the longest normal silence between two verdicts. Kills:
    a limit under it, which would page on a healthy week."""
    from bot.canary import DQ_MAX_AGE_S
    from core.data_quality import DIGEST_MAX_AGE_HOURS
    from core.scheduler import CATCHUP_CHECKS

    assert night_judge.VERDICT_CADENCE_S == 27 * 3600 + 50 * 60
    assert DQ_MAX_AGE_S["rust_shadow"] == 30 * 3600 > night_judge.VERDICT_CADENCE_S
    assert DIGEST_MAX_AGE_HOURS["rust_shadow"] == 30
    assert CATCHUP_CHECKS["rust_shadow_check"][:2] == ("rust_shadow", 26 * 3600)


def test_every_name_a_night_files_is_registered_and_reads_in_words():
    """Kills: a finding the Gate takes for an event, and a bare identifier in
    the owner's digest."""
    from core.alerting import is_condition
    from core.ch_silver import GOLD_WATCH_CONDITIONS
    from core.data_quality import HUMAN_CHECK_NAMES

    filed = {*GOLD_WATCH_CONDITIONS, UNWATCHED, PENDING, night_judge.LIVE_STALE,
             night_judge.LIVE_FAILING, night_judge.UNREACHABLE}
    assert [name for name in sorted(filed) if not is_condition(name)] == []
    assert [name for name in sorted(filed) if name not in HUMAN_CHECK_NAMES] == []


def test_state_reads_an_absent_row_as_never_shipped():
    assert Night().snapshot().state("clickhouse.nothing") == State()
