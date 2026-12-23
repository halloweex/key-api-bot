"""OD-08 (a): ClickHouse is required for the parallel period after step 13.

Postgres alone derives Silver and Gold, so the comparison of the two engines'
Gold is the only independent re-aggregation of it left. A night that did not
make it says so as `gold_values_unwatched`, CRITICAL, whatever the cause; the
comparison is `core/ch_rust_shadow.py`'s, over the copy the Rust worker ships
(until К1's last step the 07:30 job made it over a copy it had just shipped
itself). And `reconciliation_ch`, the ClickHouse arm of the 05:30 comparison
against KeyCRM, is paged on by the canary like its Postgres sibling, with a
catch-up that reads its age; the night's layer is watched the same way.

Here the night is read at the Gate: what it pages, what it announces resolved
and what it holds. The rules it judges by are `test_rust_shadow_check.py`.

Every guard here has a named mutation in the test that catches it. Whether the
canary would have paged `reconciliation_ch` over the last fourteen days is a
question about history, which
`deploy/daily_soak/22_reconciliation_ch_history.sql` answers on the host
(DN-21's bar), and which the OD-08 review found unasked.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from core import ch_history, ch_rust_shadow, ch_silver
from core.ch_rust_shadow import GOLD_SHIP, GOLD_STAMP
from core.data_quality import IntegrityIssue, Severity
from tests.helpers.alerts_journal_pg import alert_ledger
from tests.helpers.alerts_telegram import telegram_at_the_transport
from tests.helpers.ch_night import Night, cell, orders, run_the_job
from tests.helpers.dq_journal_pg import pool  # noqa: F401
from tests.helpers.orders_sync import keycrm_serving_orders, orders_in_postgres
from tests.helpers.recon_chains_mirror_landing import run_mirror_landing
from tests.integration.pg_tab_seed import needs_postgres


UNWATCHED = "gold_values_unwatched"

# What only each comparison re-examines — the CRITICALs each files today —
# named here, so the holds below say what they hold.
# `TestTheHeldConditionsAreEveryCritical` holds them to every CRITICAL the
# comparisons actually file.
GOLD_HELD = {"ch_silver_roundtrip", "ch_engines_gold_missing",
             "ch_engines_gold_extra", "ch_engines_gold_mismatch"}
ARCHIVE_HELD = {"ch_history_buckets", "ch_history_stalled"}


def _names(issues):
    return [i.check_name for i in issues]


@pytest.fixture
def night(monkeypatch):
    return Night().install(monkeypatch)


# ─── What a night says to the owner ─────────────────────────────────────────

class TestANightThatComparedSaysWhatItFound:
    """Mutation: page on `final` alone, or resolve without the findings still
    standing, and these fail."""

    @pytest.mark.asyncio
    async def test_a_clean_night_pages_nobody_and_resolves_everything(self, night):
        run = await run_the_job()
        assert run.pages == [] and run.held == set()

    @pytest.mark.asyncio
    async def test_a_different_silver_pages_at_once_and_stands(self, night):
        """At the attempt that saw it, not at 04:55."""
        night.copy_silver = orders(changed=2)
        run = await run_the_job()
        assert run.pages == [["ch_silver_roundtrip"]]
        assert run.held == {"ch_silver_roundtrip"}

    @pytest.mark.asyncio
    async def test_a_different_gold_pages_by_what_differs(self, night):
        night.copy_gold = [cell("101.00"), cell(source=4)]
        run = await run_the_job()
        assert run.pages == [["ch_engines_gold_mismatch"]]
        assert run.held == {"ch_engines_gold_mismatch"}

    @pytest.mark.asyncio
    async def test_a_warn_beside_a_clean_comparison_goes_to_the_digest_alone(self, night):
        """`rust_live_failing` says a ship failed since the good one that was
        just compared. Mutation: page every finding."""
        night.failing = {GOLD_SHIP: (1, "Code: 241.")}
        run = await run_the_job()
        assert night.names() == ["rust_live_failing"]
        assert run.pages == [] and run.held == set()


class TestANightThatDidNotCompareSaysSoAndClearsNothing:
    """The owner's decision itself. Mutation: drop the last attempt's
    `gold_values_unwatched`, or journal such a night without its error, and
    these fail."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("cause, paged", [
        (dict(written={GOLD_SHIP: -30}), [UNWATCHED]),            # the worker did not ship
        (dict(clickhouse=httpx.ConnectError("refused")), [UNWATCHED]),
        (dict(gold=[], copy_gold=[]), [UNWATCHED]),
        (dict(postgres=OSError("no route")), [UNWATCHED]),
    ], ids=["not comparable", "ClickHouse down", "both Golds empty", "Postgres down"])
    async def test_the_last_attempt_pages_and_resolves_nothing(self, night, cause, paged):
        for name, value in cause.items():
            if name == "written":
                night.written.update(value)
            else:
                setattr(night, name, value)
        run = await run_the_job(final=True)
        assert run.pages == [paged]
        assert run.held is None                       # nothing announced resolved
        assert night.journalled[0]["error_message"]   # and the layer's age stands

    @pytest.mark.asyncio
    async def test_an_attempt_before_the_last_neither_pages_nor_resolves(self, night):
        """Mutation: resolve on every attempt, and a standing page would be
        announced resolved at 01:05 by a night that had not looked yet."""
        night.written[GOLD_SHIP] = -30
        run = await run_the_job()
        assert run.pages == [] and run.held is None and night.journalled == []

    @pytest.mark.asyncio
    async def test_a_different_silver_beside_a_gold_not_compared_holds_gold(self, night):
        """Two CRITICALs in one page, and the Gold conditions neither fired nor
        looked at stay as they were. Mutation: resolve the layer without
        `unverified`, and a delivered `ch_engines_gold_mismatch` would be
        announced resolved by a night that could not look."""
        night.copy_silver = orders(changed=2)
        night.written[GOLD_STAMP] = -61
        run = await run_the_job()
        assert run.pages == [["ch_silver_roundtrip", UNWATCHED]]
        assert run.held == GOLD_HELD | {UNWATCHED}

    @pytest.mark.asyncio
    async def test_a_verdict_the_journal_refused_still_pages(self, night):
        """Mutation: page from the journalled run and not from the attempt."""
        night.copy_silver = orders(changed=2)
        night.journal_down = OSError("no route")
        run = await run_the_job()
        assert run.pages == [["ch_silver_roundtrip"]]

    @pytest.mark.asyncio
    async def test_the_morning_job_asks_clickhouse_for_gold_no_more(self, monkeypatch):
        """One verdict, one name, one layer. Mutation: file or hold the Gold
        conditions from the 07:30 job as well, and one fault pages twice."""
        monkeypatch.setenv("KS_CH_URL", "http://127.0.0.1:1")
        run = await run_mirror_landing({})
        assert run.persisted["issues"] == [] and run.held == set()


class TestARunAPersonAskedFor:
    """The alert's button and `POST /api/jobs/rust_shadow_check/trigger`."""

    @pytest.mark.asyncio
    async def test_one_that_only_came_too_soon_pages_nobody(self, night):
        """Mutation: page `gold_values_unwatched` at whoever presses it before
        the next ship."""
        night.written[GOLD_SHIP] = -30
        run = await run_the_job(requested=True)
        assert run.pages == [] and run.held is None
        assert night.names() == ["ch_reconcile_pending"]

    @pytest.mark.asyncio
    async def test_a_clean_one_resolves_by_day(self, night):
        """What the button is for: fixed at noon, announced at noon. Mutation:
        answer «tonight is journalled» to it."""
        night.judged = True
        run = await run_the_job(requested=True)
        assert run.pages == [] and run.held == set()


class TestItIsAlwaysCritical:
    """`gold_values_unwatched` was WARN while DuckDB's Gold was still compared
    against Postgres' and CRITICAL once it was not. Step 13 stood that
    comparison down for good and step 14's S14-12 deleted it: ClickHouse's
    derivation is the only independent check of Gold, so a night without it is
    CRITICAL whatever else holds. Mutation: let the severity read any mode
    again."""

    def test_critical_and_says_why(self):
        issue = ch_silver.gold_values_unwatched("x")
        assert issue.severity is Severity.CRITICAL
        assert "no second engine checked" in issue.description


class TestABlindArchiveRunResolvesNothingEither:
    """The OD-08 review's third finding: the archive's half of the same
    outage, which stayed with the 07:30 job. `reconcile_ch_history` answers
    `ch_history_unreachable` (WARN), or [] without KS_CH_URL, and neither is a
    CRITICAL — so a delivered
    `ch_history_buckets`, which resolves only when "a human repairs the
    archive copy", was announced resolved by a run that could not read the
    copy. Mutation: drop `history_unverified_conditions` from the job's
    `unverified` and the first two fail."""

    @pytest.mark.asyncio
    async def test_an_unreadable_copy_holds_the_archive_page(self, monkeypatch):
        monkeypatch.setenv("KS_CH_URL", "http://127.0.0.1:1")
        run = await run_mirror_landing({"reconcile_ch_history": [
            IntegrityIssue(check_name="ch_history_unreachable",
                           table_name="history.order_versions",
                           severity=Severity.WARN, count=1,
                           description="ConnectError")]})
        assert run.held == ARCHIVE_HELD

    @pytest.mark.asyncio
    async def test_without_ks_ch_url_the_archive_page_is_held(self, monkeypatch):
        """No KS_CH_URL: the archive half returns [], which is not a count."""
        monkeypatch.delenv("KS_CH_URL", raising=False)
        run = await run_mirror_landing({})
        assert run.held == ARCHIVE_HELD

    @pytest.mark.asyncio
    async def test_a_counted_archive_holds_nothing_of_its_own(self, monkeypatch):
        """KS_CH_URL set and the buckets counted: a delivered
        `ch_history_buckets` that the count no longer finds does resolve.
        Mutation: hold it unconditionally and this fails."""
        monkeypatch.setenv("KS_CH_URL", "http://127.0.0.1:1")
        run = await run_mirror_landing({"reconcile_ch_history": []})
        assert not ARCHIVE_HELD & run.held

    def test_a_comparison_that_raised_or_was_never_reached_holds(self, monkeypatch):
        """`compared` False: the job's `check` caught a raise, or the job never
        got that far. Mutation: drop `not compared` and this fails."""
        monkeypatch.setenv("KS_CH_URL", "http://127.0.0.1:1")
        # `ch_history_stalled` beside the buckets since L2-02 (A17).
        assert ch_history.history_unverified_conditions([], compared=False) == [
            "ch_history_buckets", "ch_history_stalled"]
        assert ch_history.history_unverified_conditions([], compared=True) == []

    @pytest.mark.asyncio
    async def test_the_unreachable_name_is_the_one_the_comparison_files(
        self, monkeypatch,
    ):
        """The hold reads a check name; this proves it is the name the
        comparison actually files when ClickHouse does not answer."""
        monkeypatch.setattr(ch_history, "configured", lambda: True)
        monkeypatch.setattr(ch_history, "_ch_max_id", AsyncMock(
            side_effect=httpx.ConnectError("connection refused")))
        issues = await ch_history.reconcile_ch_history()
        assert _names(issues) == [ch_history.HISTORY_UNREACHABLE]
        assert ch_history.history_unverified_conditions(issues, compared=True) == [
            "ch_history_buckets", "ch_history_stalled"]


# ─── What each comparison files, one run per cause ──────────────────────────


async def _night_findings(monkeypatch):
    """Every finding a night can file, one last attempt per cause: the ways it
    does not compare, what the worker's rows can say, and each thing a
    comparison that ran can find."""
    found = []
    for change in (
        dict(clickhouse=httpx.ConnectError("connection refused")),
        dict(postgres=OSError("no route")),
        dict(written={}),                                    # nobody ever shipped
        dict(gold=[], copy_gold=[]),
        dict(copy_gold=[]),
        dict(gold=[]),
        dict(copy_gold=[cell("100.02"), cell(source=4)]),
        dict(copy_silver=orders(2)),                         # an order the copy lost
        dict(failing={GOLD_SHIP: (3, "Code: 241.")}),
    ):
        one = Night(**{k: v for k, v in change.items() if k != "written"})
        if "written" in change:
            one.written = dict.fromkeys(one.written)
        one.install(monkeypatch)
        found += (await ch_rust_shadow.run_nightly(now=one.now, final=True)).issues
    # And a person's run that came before the next ship.
    soon = Night().install(monkeypatch)
    soon.written[GOLD_SHIP] = -30
    found += (await ch_rust_shadow.run_nightly(now=soon.now, requested=True)).issues
    return found


class _ArchivePool:
    """Postgres's side of the archive comparison: the id-buckets below the
    copy's ceiling, nothing waiting above it, the archive's state row and the
    heal's durable trace (`ch_history.HEAL_ROW`), which `fetchrow` is asked
    for by their names."""

    def __init__(self, buckets, *, last_ok_at, heal=None):
        self._buckets, self._last_ok_at, self._heal = buckets, last_ok_at, heal

    def acquire(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def fetch(self, _sql, *_args):
        return list(self._buckets.items())

    async def fetchrow(self, _sql, arg):
        if arg == ch_history.HEAL_ROW:
            return self._heal
        if isinstance(arg, str):
            return {"last_ok_at": self._last_ok_at, "failures_since_ok": 0}
        return {"n": 0, "oldest": None}


async def _history_findings(monkeypatch):
    """Every finding `reconcile_ch_history` files, one run per cause."""
    import core.pg

    now = datetime.now(timezone.utc)
    monkeypatch.setattr(ch_history, "configured", lambda: True)
    runs = []
    # (the copy's MAX(id), or its refusal; its buckets; Postgres's; the last
    # good ship; the heal's durable trace, as whoever shipped it stamped it)
    for max_id, copy, pg, last_ok, heal in (
        (httpx.ConnectError("connection refused"), "", {}, now, None),  # unreachable
        (20000, "1\t9999\n", {1: 10000}, now, None),                   # a short bucket
        (20000, "1\t10000\n", {1: 10000}, now - timedelta(hours=25), None),  # stalled
        (20000, "1\t10000\n", {1: 10000}, now, {"last_ok_at": now, "last_rows": 3}),  # self-healed
    ):
        monkeypatch.setattr(ch_history, "_ch_max_id", AsyncMock(
            side_effect=max_id) if isinstance(max_id, Exception)
            else AsyncMock(return_value=max_id))
        monkeypatch.setattr(ch_history, "_execute", AsyncMock(return_value=copy))
        # This process healed nothing itself; a heal reaches it by the trace.
        monkeypatch.setattr(ch_history, "last_heal", {})
        monkeypatch.setattr(core.pg, "get_pool", AsyncMock(
            return_value=_ArchivePool(pg, last_ok_at=last_ok, heal=heal)))
        runs.append(await ch_history.reconcile_ch_history())
    return [issue for run in runs for issue in run]


def _critical_names(issues):
    return {i.check_name for i in issues if i.severity is Severity.CRITICAL}


class TestTheHeldConditionsAreEveryCritical:
    """What a blind run holds is every CRITICAL its comparison can file, and
    nothing it cannot: a CRITICAL left out would be announced resolved by
    the first run that could not look. Read off the findings the comparisons
    file, cause by cause. Mutation: drop a name from either hold, or add a
    CRITICAL the hold does not name."""

    @pytest.mark.asyncio
    async def test_the_nights(self, monkeypatch):
        # `gold_values_unwatched` is the blindness itself: every night asks it
        # again, so it holds itself and is not held for anything.
        criticals = _critical_names(await _night_findings(monkeypatch)) - {UNWATCHED}
        assert criticals == set(ch_silver.GOLD_WATCH_CONDITIONS) == GOLD_HELD

    @pytest.mark.asyncio
    async def test_the_archive(self, monkeypatch):
        criticals = _critical_names(await _history_findings(monkeypatch))
        assert criticals == set(ch_history.HISTORY_WATCH_CONDITIONS) == ARCHIVE_HELD


# ─── A ClickHouse that stays down keeps paging (OD-08 review) ───────────────
#
# The 05:30 arm gates a copy more than 3 h old instead of blaming it. That run
# compared nothing against KeyCRM, and it was written as a success — status
# WARN, error_message NULL — which `fetch_last_success_ages` counts. So a
# ClickHouse that stayed down paged `dq_stale:reconciliation_ch` at most once,
# and the next morning's gated run reset the age: the canary announced the
# page resolved while ClickHouse was still down.

_DEAD_CLICKHOUSE = "clickhouse.test"


def _clickhouse_refuses(request):
    """ClickHouse down: a query sent to it is a refused connection."""
    if request.url.host == _DEAD_CLICKHOUSE:
        raise httpx.ConnectError("connection refused", request=request)
    return None


async def _copy_shipped(db, at):
    """The ClickHouse copy's last good ship, as `ch_sync` stamps it."""
    async with db.acquire() as conn:
        await conn.execute(
            "DELETE FROM meta.mirror_state WHERE table_name = 'clickhouse.silver_orders'")
        await conn.execute(
            "INSERT INTO meta.mirror_state (table_name, last_attempted_at, last_ok_at,"
            " failures_since_ok, last_rows) VALUES ('clickhouse.silver_orders', $1, $1, 0, 0)",
            at)


async def _arm(copy_age, *, ch_down=True):
    """The real `_reconcile_clickhouse`, ClickHouse refusing every query."""
    from core.scheduler import BackgroundScheduler

    now = datetime.now(timezone.utc)
    query = AsyncMock(side_effect=httpx.ConnectError("connection refused"))
    with patch("core.ch_common.configured", return_value=True), \
         patch("core.mirror_reconciliation.configured", return_value=True), \
         patch("core.pg.get_pool", new=AsyncMock()), \
         patch("core.mirror_reconciliation.fetch_watermarks", new=AsyncMock(
             return_value={"clickhouse.silver_orders": {
                 "last_ok_at": now - copy_age}})), \
         patch("core.reconciliation_io.pg_ids_updated_since",
               new=AsyncMock(return_value=set())), \
         patch("core.reconciliation_io.clickhouse_orders_in_window", new=query):
        scheduler = BackgroundScheduler.__new__(BackgroundScheduler)
        # The job's watermark, two hours back (`_run_dq_reconciliation`).
        result = await scheduler._reconcile_clickhouse(
            {}, window_start=date(2026, 7, 1), window_end=date(2026, 9, 30),
            as_of=now - timedelta(hours=2), inflight_ids=set())
    return result, query.await_count


class TestADeadClickHouseKeepsPaging:
    """Mutation: return `"error": None` from the stale gate again and all
    three fail — the gated run is a success, the second morning reads green,
    and it announces the layer's pages resolved."""

    @pytest.mark.asyncio
    async def test_a_stale_copy_compares_nothing_and_says_so(self):
        result, queried = await _arm(timedelta(hours=25, minutes=30))
        assert queried == 0                        # gated, not blamed
        assert result["discrepancies"] == []
        assert _names(result["issues"]) == ["ch_reconcile_pending"]
        assert result["error"].startswith("ch_reconcile_pending: ")
        assert "25.5 h ago" in result["error"]

    @needs_postgres
    @pytest.mark.asyncio
    async def test_the_second_morning_of_an_outage_still_pages(self, pool, monkeypatch):  # noqa: F811
        """The reviewer's two mornings, through the real 05:30 job: KeyCRM and
        ClickHouse at their transports, the journal on the test Postgres, the
        canary judging the ages the journal answers. Day 1: ClickHouse died
        at 04:00, its copy is 1.5 h old, the comparison is refused. Day 2:
        still down, the copy is 25.5 h old and gated. The last good morning
        was 54 h ago, and the page this layer delivered is still standing."""
        from bot import canary
        from core import dq_journal
        from core.alerting import delivered_conditions, raise_alert
        from core.scheduler import BackgroundScheduler

        page = "recon_ch:missing_in_dk"
        now = datetime.now(timezone.utc)
        async with orders_in_postgres(), alert_ledger(monkeypatch) as ledger:
            with pytest.MonkeyPatch.context() as mp:
                telegram_at_the_transport(mp)
                assert await raise_alert(
                    "ClickHouse lacks an order", conditions=[page],
                    bucket="test:recon_ch", group="dq:reconciliation_ch") > 0
            await dq_journal.journal_run(                     # the last good morning
                started_at=now - timedelta(hours=54), ended_at=now - timedelta(hours=54),
                as_of=now - timedelta(hours=56), window_start=date(2026, 7, 1),
                window_end=date(2026, 9, 30), layer="reconciliation_ch",
                issues=[], discrepancies=[])
            monkeypatch.setenv("KS_CH_URL", f"http://{_DEAD_CLICKHOUSE}:8123")
            keycrm_serving_orders(monkeypatch, [], answer=_clickhouse_refuses)
            scheduler = BackgroundScheduler()
            for copy_age in (timedelta(hours=1, minutes=30), timedelta(hours=25, minutes=30)):
                await _copy_shipped(pool, now - copy_age)
                await scheduler._run_dq_reconciliation()
            errors = [r["error_message"] for r in await pool.fetch(
                "SELECT error_message FROM app.data_quality_runs"
                " WHERE layer = 'reconciliation_ch' ORDER BY run_id")]
            ages = await dq_journal.last_success_ages_pg()
            held = delivered_conditions()
            resolved = await ledger.count("resolved")

        assert len(errors) == 3 and errors[0] is None and all(errors[1:])
        failures, _ = canary.check_dq_freshness(
            {"data_quality": ages},
            {"reconciliation_ch": canary.DQ_MAX_AGE_S["reconciliation_ch"]})
        assert [k for k, _ in failures] == ["dq_stale:reconciliation_ch"]
        assert ages["reconciliation_ch"]["age_seconds"] >= 54 * 3600 - 60
        # Neither blind morning announced anything resolved.
        assert held == {page: "dq:reconciliation_ch"} and resolved == 0

    @pytest.mark.asyncio
    async def test_a_fresh_copy_that_compares_is_still_a_success(self):
        """The gate did not become a blanket failure: a copy shipped after
        the job's watermark (plus Silver's floor) is compared, and a clean
        comparison carries no error."""
        from core.scheduler import BackgroundScheduler

        now = datetime.now(timezone.utc)
        with patch("core.ch_common.configured", return_value=True), \
             patch("core.mirror_reconciliation.configured", return_value=True), \
             patch("core.pg.get_pool", new=AsyncMock()), \
             patch("core.mirror_reconciliation.fetch_watermarks", new=AsyncMock(
                 return_value={"clickhouse.silver_orders": {
                     "last_ok_at": now - timedelta(minutes=40)}})), \
             patch("core.reconciliation_io.pg_ids_updated_since",
                   new=AsyncMock(return_value=set())), \
             patch("core.reconciliation_io.clickhouse_orders_in_window",
                   new=AsyncMock(return_value={})):
            scheduler = BackgroundScheduler.__new__(BackgroundScheduler)
            result = await scheduler._reconcile_clickhouse(
                {}, window_start=date(2026, 7, 1), window_end=date(2026, 9, 30),
                as_of=now - timedelta(hours=2), inflight_ids=set())
        assert result == {"issues": [], "discrepancies": [], "error": None}


# ─── Its alert names a lever ────────────────────────────────────────────────

class TestItsAlert:
    def test_a_registered_condition(self):
        """Exact-match registry: unregistered, it would be delivered as an
        inert EVENT with no resolve."""
        from core.alerting import is_condition

        for key in (UNWATCHED, *(f"dq_{what}:{layer}"
                                 for what in ("missing", "never", "stale")
                                 for layer in ("reconciliation_ch", "rust_shadow"))):
            assert is_condition(key), key

    def test_its_own_lever_not_the_gold_rebuild(self):
        """Mutation: remove the REMEDIATION entry and the longest prefix left
        is `gold_` — a warehouse rebuild, which re-aggregates nothing in a
        second engine."""
        from core.data_quality import remediation_for

        line = remediation_for([UNWATCHED])[0]
        assert "ks-rust-worker" in line
        assert "rust_shadow_check/trigger" in line
        assert remediation_for([UNWATCHED]) != remediation_for(["gold_cell_values"])

    def test_a_silver_that_differs_is_sent_to_whoever_ships_it(self):
        """Mutation: leave the lever at «wait for the hourly ch_sync» of a job
        web no longer has."""
        from core.data_quality import remediation_for

        for name in ("ch_silver_roundtrip", "ch_engines_gold_mismatch"):
            line = remediation_for([name])[0]
            assert "ks-rust-worker" in line and "rust_shadow_check/trigger" in line, name

    def test_the_page_reads_in_three_lines(self):
        from core.data_quality import format_alert_message

        msg = format_alert_message(
            "rust_shadow", Severity.CRITICAL,
            [ch_silver.gold_values_unwatched("KS_CH_URL is not set")], [])
        lines = msg.split("\n")
        assert lines[0] == ("🚨 <b>ClickHouse copy: Gold not re-checked by a second "
                            "engine (gold_values_unwatched) — 1</b>")
        assert lines[1].startswith("→ docker logs ks-rust-worker")
        assert len(lines) == 2


# ─── The diagnostic agent reads the ClickHouse runbook ──────────────────────

def _family_for(*conditions):
    """`family_for` from deploy/agent/run_agent.sh, run by bash as the host
    runs it — the function only, extracted the way the review did."""
    import subprocess
    from pathlib import Path

    script = Path(__file__).resolve().parents[2] / "deploy/agent/run_agent.sh"
    body = subprocess.run(
        ["sed", "-n", "/^family_for()/,/^}/p", str(script)],
        capture_output=True, text=True, check=True).stdout
    assert body.startswith("family_for()"), body
    out = subprocess.run(
        ["bash", "-c", body + '\nfor c in "$@"; do family_for "$c"; done', "_",
         *conditions], capture_output=True, text=True, check=True).stdout
    return dict(zip(conditions, out.split()))


class TestTheAgentReadsTheClickHouseRunbook:
    """The review's fourth finding: `gold_values_unwatched` went to the
    'default' runbook, which knows nothing of ClickHouse, and the mirror
    runbook it belongs to still called KS_CH_URL optional. After step 13 a
    CRITICAL `gold_values_unwatched` would have been diagnosed with no
    ClickHouse guidance at all. Mutation: drop `gold_values_unwatched` from
    the mirror line of `family_for` and the first test fails."""

    @pytest.mark.asyncio
    async def test_every_clickhouse_condition_reaches_the_mirror_runbook(self, monkeypatch):
        """Every CRITICAL the two ClickHouse comparisons file, cause by cause,
        what the 05:30 arm's gate says, and the canary's three keys for the arm
        and for the night's layer: the agent is woken by a page."""
        from bot import canary

        filed = _critical_names(await _night_findings(monkeypatch)
                                + await _history_findings(monkeypatch))
        assert UNWATCHED in filed and "ch_history_buckets" in filed
        gated, _ = await _arm(timedelta(hours=25, minutes=30))
        filed |= set(_names(gated["issues"]))
        for layer in ("reconciliation_ch", "rust_shadow"):
            absent = _layer_aged(layer, 3600)
            del absent["data_quality"][layer]
            for payload in (_layer_aged(layer, 31 * 3600), _layer_aged(layer, None), absent):
                failures, _ = canary.check_dq_freshness(payload)
                assert failures
                filed |= {key for key, _ in failures}
        families = _family_for(*sorted(filed))
        assert {k: f for k, f in families.items() if f != "mirror"} == {}

    def test_the_mirror_runbook_no_longer_calls_clickhouse_optional(self):
        from pathlib import Path

        text = (Path(__file__).resolve().parents[2]
                / "deploy/agent/runbooks/mirror.md").read_text(encoding="utf-8")
        header = text.splitlines()[0]
        assert UNWATCHED in header
        optional = [line for line in text.splitlines()
                    if "KS_CH_URL" in line and "опционал" in line]
        assert optional == []
        assert "OD-08 (a)" in text
        assert "table_name LIKE 'clickhouse.%'" in text
        # Who ships the copy, who judges it and where the verdict is read.
        for named in ("ks-rust-worker", "rust_shadow_check", "'rust_shadow'"):
            assert named in text, named


# ─── The two ClickHouse layers and the canary ───────────────────────────────

def _layer_aged(layer, age_seconds):
    from tests.helpers.canary_payload import _healthy_payload

    payload = _healthy_payload()
    payload["data_quality"][layer]["age_seconds"] = age_seconds
    return payload


def _ch_layer_aged(age_seconds):
    return _layer_aged("reconciliation_ch", age_seconds)


class TestTheCanaryPagesAJudgeThatStopped:
    """`gold_values_unwatched` is what a night says of itself; a job that never
    runs says nothing, and this is who notices. Mutation: drop `rust_shadow`
    from DQ_MAX_AGE_S and the first two fail; set it to a day and the last
    does, on every night that settles later than the one before."""

    @pytest.mark.parametrize("age, key", [
        (31 * 3600, "dq_stale:rust_shadow"), (None, "dq_never:rust_shadow")])
    def test_a_silent_judge_is_paged(self, age, key):
        from bot import canary

        failures, _ = canary.check_dq_freshness(_layer_aged("rust_shadow", age))
        assert [k for k, _ in failures] == [key]

    def test_a_layer_gone_from_the_block_is_paged(self):
        from bot import canary

        payload = _layer_aged("rust_shadow", 3600)
        del payload["data_quality"]["rust_shadow"]
        failures, _ = canary.check_dq_freshness(payload)
        assert [k for k, _ in failures] == ["dq_missing:rust_shadow"]

    def test_the_longest_gap_between_two_nights_is_not(self):
        """01:05 one night, 04:55 the next."""
        from bot import canary

        failures, _ = canary.check_dq_freshness(
            _layer_aged("rust_shadow", ch_rust_shadow.VERDICT_CADENCE_S))
        assert failures == []


class TestTheCanaryPagesReconciliationCh:
    """Through the default thresholds on purpose: the watch is the entry in
    DQ_MAX_AGE_S. Mutation: drop it and the first four fail."""

    def test_silent_31h_fails(self):
        from bot import canary

        failures, ages = canary.check_dq_freshness(_ch_layer_aged(31 * 3600))
        assert [k for k, _ in failures] == ["dq_stale:reconciliation_ch"]
        assert ages["reconciliation_ch"] == 31 * 3600

    def test_absent_from_the_block_fails(self):
        from bot import canary

        payload = _ch_layer_aged(3600)
        del payload["data_quality"]["reconciliation_ch"]
        failures, _ = canary.check_dq_freshness(payload)
        assert [k for k, _ in failures] == ["dq_missing:reconciliation_ch"]

    def test_never_succeeded_fails(self):
        """What a web without KS_CH_URL looks like: `_reconcile_clickhouse`
        returns None and no run is ever written."""
        from bot import canary

        failures, _ = canary.check_dq_freshness(_ch_layer_aged(None))
        assert [k for k, _ in failures] == ["dq_never:reconciliation_ch"]

    @pytest.mark.asyncio
    async def test_pages_through_run_canary_as_a_warning(self):
        from bot import canary
        from tests.helpers.canary_payload import DASHBOARD, _mock_transport

        payload = _ch_layer_aged(31 * 3600)
        future = datetime.now(timezone.utc) + timedelta(days=60)
        cert = {"notAfter": future.strftime("%b %d %H:%M:%S %Y GMT")}
        async with _mock_transport(lambda r: httpx.Response(200, json=payload)) as client:
            with patch.object(canary, "_fetch_peer_cert", return_value=cert):
                result = await canary.run_canary(DASHBOARD, client=client)
        assert result.severity == "warn"
        assert result.failure_keys == ["dq_stale:reconciliation_ch"]

    def test_29h_passes(self):
        from bot import canary

        failures, _ = canary.check_dq_freshness(_ch_layer_aged(29 * 3600))
        assert failures == []

    def test_same_limit_as_its_postgres_sibling_and_the_digest(self):
        from bot import canary
        from core.data_quality import DIGEST_MAX_AGE_HOURS

        assert canary.DQ_MAX_AGE_S["reconciliation_ch"] == \
            canary.DQ_MAX_AGE_S["reconciliation_pg"] == 30 * 3600
        assert DIGEST_MAX_AGE_HOURS["reconciliation_ch"] * 3600 == \
            canary.DQ_MAX_AGE_S["reconciliation_ch"]


# ─── The first probe after a start never beats the catch-up ─────────────────

class TestNoLayerPagesBeforeItsCatchUp:
    """The canary's first probe is 90 s after the bot starts; the catch-up runs
    minutes after web starts. A layer between the catch-up's limit and the
    canary's at a restart is refreshed before it can page — but only if some
    catch-up reads that layer's age. Mutation: take `reconciliation_ch` out of
    `CATCHUP_SIBLING_LAYERS` and the first test fails; widen the catch-up's
    limit to 30 h and the second."""

    @staticmethod
    def _catchup_limit_by_layer():
        from core.scheduler import CATCHUP_CHECKS, CATCHUP_SIBLING_LAYERS

        limits = {}
        for job_id, (layer, max_age_s, _delay) in CATCHUP_CHECKS.items():
            for name in (layer, *CATCHUP_SIBLING_LAYERS.get(job_id, ())):
                limits[name] = max_age_s
        return limits

    def test_every_paged_layer_is_read_by_a_catch_up(self):
        from bot import canary

        assert set(canary.DQ_MAX_AGE_S) <= set(self._catchup_limit_by_layer())

    def test_every_catch_up_fires_before_its_page(self):
        from bot import canary

        limits = self._catchup_limit_by_layer()
        for layer, page_after in canary.DQ_MAX_AGE_S.items():
            assert limits[layer] < page_after, layer


def _ages(**by_layer):
    return {layer: {"last_success_at": None if age is None else "2026-09-30T05:30:00+03:00",
                    "age_seconds": age}
            for layer, age in by_layer.items()}


class TestTheReconciliationCatchUpReadsItsArms:
    @pytest.fixture
    def stores(self, monkeypatch):
        monkeypatch.setenv("KS_PG_DSN", "postgresql://u:p@127.0.0.1:1/x")
        monkeypatch.setenv("KS_CH_URL", "http://127.0.0.1:1")

    @staticmethod
    async def _queued(monkeypatch, ages):
        from tests.helpers.fake_scheduler import _scheduler_with

        # Which arms this host writes is read off `stores`' environment.
        scheduler = _scheduler_with(monkeypatch, ages, writes_layers=None)
        await scheduler._schedule_catchup_runs()
        return set(scheduler._scheduler.added)

    @pytest.mark.asyncio
    async def test_an_arm_that_failed_its_last_run_is_caught_up(self, monkeypatch, stores):
        """The DuckDB half ran at 05:30, the ClickHouse arm raised; a deploy
        at 08:00 finds the arm at 26.5 h. Without the catch-up it pages at
        11:30 though one run would have cleared it."""
        queued = await self._queued(monkeypatch, _ages(
            reconciliation=3 * 3600, integrity=3600, reconciliation_pg=3 * 3600,
            reconciliation_ch=int(26.5 * 3600)))
        assert "dq_reconciliation_catchup" in queued

    @pytest.mark.asyncio
    async def test_an_arm_that_never_succeeded_is_caught_up(self, monkeypatch, stores):
        queued = await self._queued(monkeypatch, _ages(
            reconciliation=3 * 3600, integrity=3600, reconciliation_ch=None))
        assert "dq_reconciliation_catchup" in queued

    @pytest.mark.asyncio
    async def test_the_postgres_arm_too(self, monkeypatch, stores):
        queued = await self._queued(monkeypatch, _ages(
            reconciliation=3 * 3600, integrity=3600, reconciliation_pg=27 * 3600))
        assert "dq_reconciliation_catchup" in queued

    @pytest.mark.asyncio
    async def test_fresh_arms_queue_nothing(self, monkeypatch, stores):
        queued = await self._queued(monkeypatch, _ages(
            reconciliation=3 * 3600, integrity=3600, reconciliation_pg=3 * 3600,
            reconciliation_ch=3 * 3600))
        assert queued == set()

    @pytest.mark.asyncio
    async def test_a_host_without_clickhouse_does_not_loop(self, monkeypatch, stores):
        """No KS_CH_URL: the arm is never written, so its null age would queue
        a KeyCRM re-fetch on every start. Mutation: drop the `_writes_layer`
        condition and this queues."""
        monkeypatch.delenv("KS_CH_URL")
        queued = await self._queued(monkeypatch, _ages(
            reconciliation=3 * 3600, integrity=3600, reconciliation_ch=None))
        assert queued == set()

    @pytest.mark.asyncio
    async def test_clickhouse_without_postgres_does_not_loop(self, monkeypatch, stores):
        """KS_CH_URL but no KS_PG_DSN: `_reconcile_clickhouse` returns None on
        the Postgres half of its gate as well (its watermark and exclusion set
        live in Postgres), so the layer is never written here either. The
        review's surviving mutation: gate `reconciliation_ch` on
        `ch_common.configured()` alone and this queues a KeyCRM re-fetch on
        every start."""
        from core.scheduler import _writes_layer

        monkeypatch.delenv("KS_PG_DSN")
        assert not _writes_layer("reconciliation_ch")
        queued = await self._queued(monkeypatch, _ages(
            reconciliation=3 * 3600, integrity=3600, reconciliation_ch=None))
        assert queued == set()

    @pytest.mark.asyncio
    async def test_an_arm_the_reader_did_not_report_is_no_evidence(
        self, monkeypatch, stores,
    ):
        queued = await self._queued(monkeypatch, _ages(
            reconciliation=3 * 3600, integrity=3600))
        assert queued == set()


# ─── Production, one evening ────────────────────────────────────────────────
#
# /api/health as production published it on 2026-09-30 (correlation id
# dropped; the endpoint is public and carries no host, user or text). KS_CH_URL
# is set there, and that evening reconciliation_ch's last success was the same
# 05:30 run as the DuckDB and Postgres halves. One snapshot: it shows the
# canary's shape agrees with production's payload, not that no morning of the
# last fourteen would have paged. That is the history check's question, and
# `TestTheHistoryIsAskedForEveryPagedArm` holds that it exists.


class TestTheHistoryIsAskedForEveryPagedArm:
    """The OD-08 review's second finding: DN-21 put `reconciliation_pg` under
    the canary only on a history read over fourteen days, and nothing asked
    the same of `reconciliation_ch`. Every arm of the 05:30 job the canary
    pages on has a stage-4 soak check that reads its history against the
    canary's own limit. Mutation: delete 22_reconciliation_ch_history.sql and
    this fails."""

    def test_every_paged_arm_has_its_history_check(self):
        import re
        from pathlib import Path

        from bot.canary import DQ_MAX_AGE_S
        from core.scheduler import CATCHUP_SIBLING_LAYERS

        soak = Path(__file__).resolve().parents[2] / "deploy/daily_soak"
        judged = {}
        for path in sorted(soak.glob("*.sql")):
            code = re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))
            if "canary_max_age" not in code:
                continue
            m = re.search(r"layer_runs AS \(.*?r\.layer = '(\w+)'", code, flags=re.S)
            if m:
                judged[m.group(1)] = path.name
        arms = [a for a in CATCHUP_SIBLING_LAYERS["dq_reconciliation"]
                if a in DQ_MAX_AGE_S]
        assert arms == ["reconciliation_pg", "reconciliation_ch"]
        assert {a: judged.get(a) for a in arms} == {
            "reconciliation_pg": "20_reconciliation_pg_history.sql",
            "reconciliation_ch": "22_reconciliation_ch_history.sql",
        }
