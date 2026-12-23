"""The two engines' Gold, compared when a day differs in both grains (L2-01).

Gold holds a fine row per source and a roll-up per day (`source_id` NULL), so
a real divergence between Postgres's and ClickHouse's aggregations touches a
day's fine rows and its roll-up together. `compare_gold_cells` sorted the
cell keys `(date, sales_type, source_id)` as they came, and Python cannot
order `None` against an `int`: that shape — the one the comparison exists
for — raised `TypeError`, and the job filed `gold_values_unwatched` ("the
comparison raised", naming `KS_CH_URL`) in place of the finding, losing the
round-trip finding built beside it.

Mutation: sort the raw keys again (drop `key=_cell_order`) and every test
here that compares a day in both grains fails.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from core import ch_rust_shadow, ch_silver
from core.ch_silver import compare_gold_cells
from core.pg_gold import GOLD_COLUMNS

DAY = date(2026, 10, 1)


def _cell(source, revenue: str, day: date = DAY):
    row = [day, "retail", source] + [0] * (len(GOLD_COLUMNS) - 3)
    row[GOLD_COLUMNS.index("revenue")] = Decimal(revenue)
    row[GOLD_COLUMNS.index("avg_order_value")] = Decimal("0.00")
    return tuple(row)


def _names(issues):
    return [i.check_name for i in issues]


class TestBothGrainsAtOnce:
    def test_a_fine_row_and_its_roll_up_differing_is_a_mismatch(self):
        pg = [_cell(4, "1000"), _cell(None, "1000")]
        ch = [_cell(4, "900"), _cell(None, "900")]
        issues = compare_gold_cells(pg, ch)
        assert _names(issues) == ["ch_engines_gold_mismatch"]
        assert issues[0].count == 2

    def test_a_day_missing_in_both_grains_is_missing(self):
        pg = [_cell(4, "1000"), _cell(1, "50"), _cell(None, "1050")]
        issues = compare_gold_cells(pg, [])
        assert _names(issues) == ["ch_engines_gold_missing"]
        assert issues[0].count == 3

    def test_a_day_only_clickhouse_holds_in_both_grains_is_extra(self):
        ch = [_cell(4, "1000"), _cell(None, "1000")]
        issues = compare_gold_cells([], ch)
        assert _names(issues) == ["ch_engines_gold_extra"]

    def test_the_roll_up_sorts_first_in_its_day(self):
        assert sorted([(DAY, "retail", 4), (DAY, "retail", None), (DAY, "b2b", 1)],
                      key=ch_silver._cell_order) == [
            (DAY, "b2b", 1), (DAY, "retail", None), (DAY, "retail", 4)]

    def test_the_cent_of_tolerance_on_the_average_stays(self):
        a, b = list(_cell(None, "10")), list(_cell(None, "10"))
        i = GOLD_COLUMNS.index("avg_order_value")
        a[i], b[i] = Decimal("3.33"), Decimal("3.34")
        assert compare_gold_cells([tuple(a)], [tuple(b)]) == []


class TestTheNightGetsTheFindingNotTheBlindness:
    def test_a_night_files_the_value_and_the_round_trip_findings(self):
        """The shape that raised, through the night's whole comparison: the
        value finding and the Silver finding built before it both come back,
        and nothing says the comparison did not run."""
        now = datetime(2026, 10, 2, 2, tzinfo=timezone.utc)
        state = ch_rust_shadow.State
        snap = ch_rust_shadow.Snapshot(
            now=now, switch="rust", silver=[(1, "shipped")],
            gold=[_cell(4, "1000"), _cell(None, "1000")],
            states={
                ch_rust_shadow.SILVER_STAMP: state(now - timedelta(hours=2)),
                ch_rust_shadow.GOLD_STAMP: state(now - timedelta(hours=2)),
                ch_rust_shadow.SILVER_SHIP: state(now - timedelta(minutes=20)),
                ch_rust_shadow.GOLD_SHIP: state(now - timedelta(minutes=19)),
            })
        verdict = ch_rust_shadow.Verdict()
        # The copy's Silver came back empty: its one row lost.
        ch_rust_shadow.judge_copy(
            snap, [], [_cell(4, "900"), _cell(None, "900")], verdict)

        assert _names(verdict.issues) == ["ch_silver_roundtrip", "ch_engines_gold_mismatch"]
        assert verdict.complete and verdict.reasons == []
