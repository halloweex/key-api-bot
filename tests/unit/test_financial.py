"""The «Финансы» page's rules (`core/financial.py`), on invented numbers.

Each rule of the page's contract is held here by itself — the groups by id,
the window, the rounding, the cost of goods sold, the completeness of a
month's journal, what is hidden and what is missing, the pairing of stock
edits that undo each other — and then `assemble` on one invented quarter,
where every figure of the answer is worked out by hand below. The reads
behind the rules are `tests/integration/test_financial_pg.py`'s; the route
is `tests/unit/test_financial_api.py`'s.
"""
from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from core import financial as F

D = Decimal
UTC = timezone.utc


def tm(amount, entries: int) -> F.TypeMonth:
    return F.TypeMonth(D(str(amount)), entries)


# ─── The groups are numbers ──────────────────────────────────────────────────


class TestTheGroups:
    def test_the_groups_and_their_order(self):
        assert F.GROUPS == ("internal", "delivery", "team", "ads", "store", "other", "writeoffs")

    def test_every_type_is_filed_as_the_contract_files_it(self):
        filed = {}
        for type_id, group in F.TYPE_GROUPS.items():
            filed.setdefault(group, set()).add(type_id)
        assert filed == {
            "delivery": {1, 2, 4, 11, 16, 17},
            "team": {9, 3, 24, 28, 25, 27, 29},
            "ads": {18, 21, 23},
            "store": {31},
            "other": {19, 13, 10, 20, 26, 22},
            "taxes": {12},
            "investments": {30},
            "suppliers": {14, 15},
        }
        assert F.SALARY_TYPE_ID == 9
        assert F.group_of(F.SALARY_TYPE_ID) == F.PRIVATE_GROUP == "team"

    @pytest.mark.parametrize("type_id", [None, 0, 32, 999])
    def test_a_type_filed_nowhere_is_other(self, type_id):
        assert F.group_of(type_id) == "other"

    def test_the_import_rows_are_each_job_s_own(self):
        """`meta.mirror_state` is keyed by each job's `STATE_ROW`: a renamed
        row would leave the page reading an import that never ran."""
        from core import bank_statement, finance_journal, goods_movements

        assert F.IMPORTS == {"journal": finance_journal.STATE_ROW,
                             "stock": goods_movements.STATE_ROW,
                             "bank": bank_statement.STATE_ROW}
        assert F.ORDER_EXPENSES_TABLE == "bronze.expenses"


# ─── The window ──────────────────────────────────────────────────────────────


class TestTheWindow:
    def test_thirteen_months_end_with_the_one_still_going(self):
        window = F.Window.ending(date(2026, 3, 21), 13)
        assert window.months == tuple(
            ["2025-03", "2025-04", "2025-05", "2025-06", "2025-07", "2025-08", "2025-09",
             "2025-10", "2025-11", "2025-12", "2026-01", "2026-02", "2026-03"])
        assert window.partial_month == "2026-03"
        assert (window.start, window.end) == (date(2025, 3, 1), date(2026, 3, 31))
        assert window.before_start == date(2025, 2, 1)
        assert window.journal_start == date(2024, 9, 1)
        assert window.edits_start == date(2025, 2, 26)

    @pytest.mark.parametrize("count,first", [(2, "2025-12"), (25, "2024-01")])
    def test_across_a_year(self, count, first):
        window = F.Window.ending(date(2026, 1, 5), count)
        assert len(window.months) == count
        assert window.months[0] == first and window.months[-1] == "2026-01"

    def test_a_window_holds_a_month(self):
        with pytest.raises(ValueError):
            F.Window.ending(date(2026, 1, 5), 0)

    def test_its_bounds_are_kyiv_midnights(self):
        window = F.Window.ending(date(2026, 6, 30), 2)
        # The day after the window's last is 1 July, in summer time.
        assert window.upper == datetime(2026, 6, 30, 21, 0, tzinfo=UTC)
        assert window.tomorrow == datetime(2026, 6, 30, 21, 0, tzinfo=UTC)
        assert F.kyiv_midnight(date(2026, 1, 1)) == datetime(2025, 12, 31, 22, 0, tzinfo=UTC)

    def test_today_is_kyiv_s(self):
        assert F.kyiv_today(datetime(2026, 12, 31, 22, 30, tzinfo=UTC)) == date(2027, 1, 1)
        assert F.kyiv_today(datetime(2026, 12, 31, 21, 59, tzinfo=UTC)) == date(2026, 12, 31)

    def test_months_move_and_end(self):
        assert F.shift_month("2026-01", -1) == "2025-12"
        assert F.shift_month("2025-12", 1) == "2026-01"
        assert F.shift_month("2026-03", -15) == "2024-12"
        assert F.last_day("2028-02") == date(2028, 2, 29)
        assert F.last_day("2026-12") == date(2026, 12, 31)


# ─── Money ───────────────────────────────────────────────────────────────────


class TestWholeUnits:
    @pytest.mark.parametrize("value,expected", [
        (D("2.5"), 3), (D("-2.5"), -3), (D("2.4999"), 2), (D("-0.5"), -1),
        (D("0.49"), 0), (7, 7), (None, None),
    ])
    def test_half_away_from_zero(self, value, expected):
        assert F.whole(value) == expected

    def test_after_summing_never_before(self):
        """Three halves are one and a half, which is two; each rounded first
        would make three."""
        assert F.whole(sum([D("0.5")] * 3)) == 2


class TestTheCostOfGoodsSold:
    def test_the_internal_shipments_are_not_goods_sold(self):
        assert F.cogs_sold(D("1000.50"), D("150.25")) == D("850.25")


# ─── Completeness ────────────────────────────────────────────────────────────


def months_of(year_month: str, values) -> dict:
    """Salaries for the months before `year_month`, the nearest first."""
    return {F.shift_month(year_month, -k): D(str(v)) for k, v in enumerate(values, start=1)}


class TestCompleteness:
    def test_the_month_still_going_never_is(self):
        salaries = {"2026-05": D(999), **months_of("2026-05", [100] * 6)}
        assert F.completeness("2026-05", "2026-05", salaries) == (False, "partial")

    @pytest.mark.parametrize("salary,verdict", [
        (1, (True, None)), (0, (False, "no_salaries")),
    ])
    def test_with_fewer_than_three_prior_months_any_salary_will_do(self, salary, verdict):
        salaries = {"2026-05": D(salary), **months_of("2026-05", [900, 0, 800])}
        assert F.completeness("2026-05", "2026-06", salaries) == verdict

    @pytest.mark.parametrize("salary,verdict", [
        ("100", (True, None)),               # exactly half the median
        ("99.99", (False, "low_salaries")),
        ("0", (False, "no_salaries")),
        ("5000", (True, None)),
    ])
    def test_with_three_or_more_half_the_median_will_do(self, salary, verdict):
        salaries = {"2026-05": D(salary), **months_of("2026-05", [300, 200, 100])}
        assert F.completeness("2026-05", "2026-06", salaries) == verdict

    def test_an_even_count_takes_the_middle_two(self):
        prior = months_of("2026-05", [400, 300, 200, 100])       # median 250
        assert F.completeness("2026-05", "2026-06", {"2026-05": D(125), **prior}) == (True, None)
        assert F.completeness("2026-05", "2026-06", {"2026-05": D(124), **prior}) == (
            False, "low_salaries")

    def test_a_month_without_salaries_is_not_a_prior(self):
        # 300, 200, 100 and three empty months: the median is 200, not 50.
        prior = months_of("2026-05", [300, 0, 200, 0, 100, 0])
        assert F.completeness("2026-05", "2026-06", {"2026-05": D(99), **prior}) == (
            False, "low_salaries")

    def test_only_six_months_back(self):
        # Three salaries, but the third seven months back: fewer than three count.
        prior = months_of("2026-05", [300, 0, 0, 0, 0, 200, 100])
        assert F.completeness("2026-05", "2026-06", {"2026-05": D(1), **prior}) == (True, None)

    def test_a_negative_month_is_no_salaries(self):
        assert F.completeness("2026-05", "2026-06", {"2026-05": D(-10)}) == (
            False, "no_salaries")

    def test_a_journal_nobody_can_read_holds_no_salaries(self):
        assert F.completeness("2026-05", "2026-06", None) == (False, "no_salaries")


# ─── What is hidden ──────────────────────────────────────────────────────────


class TestHiding:
    def test_a_team_type_with_one_or_two_entries_is_hidden(self):
        hidden = F.hidden_types({9: tm(5000, 7), 25: tm(300, 2), 27: tm(200, 1),
                                 3: tm(100, 3)})
        assert hidden == {25, 27}

    def test_no_other_group_hides_anything(self):
        assert F.hidden_types({11: tm(50, 1), 18: tm(70, 2), 31: tm(90, 1),
                               19: tm(10, 1), 12: tm(40, 1), 14: tm(80, 1),
                               None: tm(5, 1), 99: tm(6, 2)}) == frozenset()

    def test_one_hidden_takes_the_smallest_shown_with_it(self):
        hidden = F.hidden_types({9: tm(5000, 7), 25: tm(300, 3), 3: tm(400, 5),
                                 27: tm(200, 1)})
        assert hidden == {27, 25}

    def test_a_tie_goes_to_the_lower_id(self):
        hidden = F.hidden_types({28: tm(300, 3), 25: tm(300, 3), 27: tm(200, 2)})
        assert hidden == {27, 25}

    def test_a_type_at_zero_is_not_the_one_taken(self):
        hidden = F.hidden_types({9: tm(5000, 7), 25: tm(0, 4), 27: tm(200, 1)})
        assert hidden == {27, 9}

    def test_two_hidden_take_nothing_more(self):
        hidden = F.hidden_types({9: tm(5000, 7), 25: tm(300, 2), 27: tm(200, 1),
                                 3: tm(100, 9)})
        assert hidden == {25, 27}

    def test_one_hidden_with_nothing_else_shown_stays_alone(self):
        assert F.hidden_types({27: tm(200, 1), 11: tm(50, 4)}) == {27}


class TestMissing:
    @pytest.mark.parametrize("amount,previous,partial,missing", [
        (D(0), D(10), False, True),
        (D(0), D(10), True, False),       # never in the month still going
        (D(0), D(0), False, False),
        (D(0), D(-5), False, False),
        (D(1), D(10), False, False),
        (D(0), None, False, False),       # a previous month nobody can know
        (None, D(10), False, False),
    ])
    def test_nothing_now_where_the_month_before_had_something(
            self, amount, previous, partial, missing):
        assert F.is_missing(amount, previous, partial) is missing


# ─── The warehouse's edits ───────────────────────────────────────────────────

T0 = datetime(2026, 2, 10, 9, 0, tzinfo=UTC)


def line(line_id, offer, quantity, at, price="10", month="2026-02") -> F.EditLine:
    return F.EditLine(line_id, offer, quantity, D(price), at, month)


class TestReversals:
    def test_an_exact_opposite_within_a_day_undoes_it(self):
        lines = [line(1, 7, -3, T0), line(2, 7, 3, T0 + timedelta(hours=5))]
        assert F.reversed_edit_lines(lines) == {1, 2}

    def test_in_either_order(self):
        lines = [line(1, 7, 3, T0), line(2, 7, -3, T0 + timedelta(hours=5))]
        assert F.reversed_edit_lines(lines) == {1, 2}

    def test_a_day_apart_still_does_and_a_second_more_does_not(self):
        day = [line(1, 7, -3, T0), line(2, 7, 3, T0 + timedelta(hours=24))]
        assert F.reversed_edit_lines(day) == {1, 2}
        later = [line(1, 7, -3, T0), line(2, 7, 3, T0 + timedelta(hours=24, seconds=1))]
        assert F.reversed_edit_lines(later) == frozenset()

    @pytest.mark.parametrize("other", [
        line(2, 8, 3, T0 + timedelta(hours=1)),      # another offer
        line(2, 7, 2, T0 + timedelta(hours=1)),      # not the exact opposite
        line(2, 7, -3, T0 + timedelta(hours=1)),     # the same sign
    ])
    def test_nothing_else_undoes_it(self, other):
        assert F.reversed_edit_lines([line(1, 7, -3, T0), other]) == frozenset()

    def test_each_line_once_the_closest_first(self):
        lines = [line(1, 7, -2, T0),
                 line(2, 7, 2, T0 + timedelta(hours=2)),
                 line(3, 7, 2, T0 + timedelta(hours=1))]
        assert F.reversed_edit_lines(lines) == {1, 3}

    def test_greedily_by_time_then_by_the_lines_ids(self):
        # Two write-offs an hour from one arrival: the lower id takes it.
        lines = [line(5, 7, -2, T0 - timedelta(hours=1)),
                 line(4, 7, -2, T0 + timedelta(hours=1)),
                 line(6, 7, 2, T0)]
        assert F.reversed_edit_lines(lines) == {4, 6}

    def test_a_taken_line_leaves_its_rival_unpaired(self):
        """Greedy, as the measured walk was: the closest pair is taken, and
        the write-off that was further from the arrival stays a write-off."""
        lines = [line(1, 7, -2, T0),
                 line(2, 7, 2, T0 + timedelta(minutes=10)),
                 line(3, 7, -2, T0 + timedelta(minutes=30))]
        assert F.reversed_edit_lines(lines) == {1, 2}

    def test_a_zero_quantity_never_pairs(self):
        assert F.reversed_edit_lines([line(1, 7, 0, T0), line(2, 7, 0, T0)]) == frozenset()


class TestEditTotals:
    def test_gross_and_net_each_line_in_its_own_month(self):
        lines = [
            line(1, 7, -2, T0, price="100"),                       # reversed by 2
            line(2, 7, 2, T0 + timedelta(hours=3), price="100"),
            line(3, 8, -3, T0, price="50"),                         # a write-off
            line(4, 9, 10, T0, price="30"),                         # an arrival
            # a pair across the month's end: each side leaves its own month
            line(5, 10, -1, datetime(2026, 2, 28, 21, 0, tzinfo=UTC), price="20"),
            line(6, 10, 1, datetime(2026, 2, 28, 23, 0, tzinfo=UTC), price="20", month="2026-03"),
        ]
        totals = F.edit_totals(lines, F.reversed_edit_lines(lines))
        assert totals["2026-02"] == F.EditTotals(
            writeoffs_gross=D(370), writeoffs_net=D(150),
            arrivals_gross=D(500), arrivals_net=D(300))
        assert totals["2026-03"] == F.EditTotals(arrivals_gross=D(20), arrivals_net=D(0))


# ─── The answer, on one invented quarter ─────────────────────────────────────

LAST_OK = datetime(2026, 4, 15, 0, 26, 7, 123456, tzinfo=UTC)
GOOD = F.ImportState(LAST_OK, 0)

# The salaries of the six months before the window: 30 000 each.
PRIOR = {m: {9: tm(30000, 4)} for m in
         ("2025-07", "2025-08", "2025-09", "2025-10", "2025-11")}
JOURNAL = {
    **PRIOR,
    "2025-12": {9: tm(30000, 4), 11: tm(700, 2)},
    "2026-01": {
        9: tm(31000, 5),      # salaries: complete (half the median is 15 000)
        25: tm(5000, 3),
        27: tm(1234, 1),      # one entry: hidden
        3: tm(2222, 4),       # the smallest shown: hidden with it
        11: tm(800, 2),
        18: tm(6000, 3),
        31: tm(3000, 2),
        19: tm(1500, 6),
        99: tm(100, 1),       # filed nowhere: other
        None: tm(50, 1),      # no type: other
        12: tm(4000, 1),
        30: tm(2500, 1),
        14: tm(9000, 2),
    },
    "2026-02": {
        9: tm(10007, 2),      # low salaries, and two entries: hidden
        25: tm(4321, 3),      # the only other shown: hidden with it
        18: tm(5000, 3),
    },
    "2026-03": {
        25: tm(4500, 4),      # no salaries at all
        18: tm(5500, 3),
    },
    "2026-04": {
        9: tm(32000, 6),
        25: tm(1000, 3),
    },
}
HIDDEN_AMOUNTS = (1234, 2222, 10007, 4321)


def quarter(**overrides) -> F.Inputs:
    """January to April 2026 on 15 April, every figure invented."""
    imports = {F.JOURNAL_TABLE: GOOD, F.STOCK_TABLE: GOOD,
               F.BANK_TABLE: F.ImportState(LAST_OK, 2),
               F.ORDER_EXPENSES_TABLE: F.ImportState(LAST_OK, 0, LAST_OK)}
    values = dict(
        window=F.Window.ending(date(2026, 4, 15), 4),
        revenue={"2026-01": D("100000.40"), "2026-02": D("90000"), "2026-03": D("80000"),
                 "2026-04": D("20000")},
        cogs_all={"2026-01": D("40000.30"), "2026-02": D("36000"), "2026-03": D("30000"),
                  "2026-04": D("8000")},
        cogs_internal={"2026-01": D("1000.20"), "2026-02": D("900"), "2026-04": D("100")},
        order_expenses={"2025-12": D("2500"), "2026-01": D("2000.25"), "2026-03": D("1800"),
                        "2026-04": D("600")},
        journal=JOURNAL,
        type_names={9: "Pay", 25: "Design", 27: "Content", 3: "Bonus", 11: "Boxes",
                    18: "Ads", 31: "Shop", 19: "Site", 12: "Tax", 30: "Repairs",
                    14: "Goods", 1: "Courier"},
        receipts={"2026-01": F.Receipts(D("10000"), D("2000"))},
        edit_lines=[
            # undone within the day: neither counts net
            line(1, 1, -2, datetime(2026, 1, 10, 10, tzinfo=UTC), "100", "2026-01"),
            line(2, 1, 2, datetime(2026, 1, 10, 20, tzinfo=UTC), "100", "2026-01"),
            line(3, 2, -3, datetime(2026, 1, 12, 9, tzinfo=UTC), "50", "2026-01"),
            line(4, 3, 10, datetime(2026, 1, 15, 9, tzinfo=UTC), "30", "2026-01"),
            # a pair across the window's start: December's side is not counted
            line(6, 5, -1, datetime(2025, 12, 31, 20, tzinfo=UTC), "20", "2025-12"),
            line(7, 5, 1, datetime(2026, 1, 1, 8, tzinfo=UTC), "20", "2026-01"),
            line(5, 4, -1, datetime(2026, 2, 3, 9, tzinfo=UTC), "40", "2026-02"),
        ],
        stock_value={"2025-12": D("50000"), "2026-01": D("52000.50"), "2026-03": D("51000")},
        bank={"2026-01": {"UAH": F.BankMonth(D("70000.50"), D("65000"), D("20000")),
                          "EUR": F.BankMonth(D("0"), D("120.40"), D("120.40")),
                          "USD": F.BankMonth(D("10"), D("5"), D("0"))},
              "2026-02": {"UAH": F.BankMonth(D("50000"), D("55000"), D("0"))}},
        freshness={"revenue": date(2026, 4, 15), "journal": date(2026, 4, 10),
                   "stock": date(2026, 4, 14), "bank": date(2026, 4, 15)},
        imports=imports,
    )
    values.update(overrides)
    return F.Inputs(**values)


def months(answer) -> dict:
    return {m["month"]: m for m in answer["by_month"]}


def rows(month) -> dict:
    return {r["key"]: r for r in month["types"]}


class TestTheAnswer:
    def test_its_frame(self):
        answer = F.assemble(quarter())
        assert answer["as_of"] == "2026-04-15"
        assert answer["months"] == ["2026-01", "2026-02", "2026-03", "2026-04"]
        assert answer["partial_month"] == "2026-04"
        assert answer["groups"] == list(F.GROUPS)
        assert answer["freshness"] == {"revenue": "2026-04-15", "journal": "2026-04-10",
                                       "stock": "2026-04-14", "bank": "2026-04-15"}
        assert answer["imports"] == {
            "journal": {"last_ok_at": "2026-04-15T00:26:07Z", "failing": False},
            "stock": {"last_ok_at": "2026-04-15T00:26:07Z", "failing": False},
            "bank": {"last_ok_at": "2026-04-15T00:26:07Z", "failing": True},
        }
        assert [m["month"] for m in answer["by_month"]] == answer["months"]
        assert set(answer["by_month"][0]) == {
            "month", "partial", "complete", "incomplete_reason", "revenue", "cogs",
            "expenses", "groups", "remainder", "taxes", "investments", "after_taxes",
            "types", "stock", "bank"}

    def test_a_complete_month(self):
        january = months(F.assemble(quarter()))["2026-01"]
        assert (january["partial"], january["complete"], january["incomplete_reason"]) == (
            False, True, None)
        assert january["revenue"] == 100000
        assert january["cogs"] == 39000                       # 40 000.30 − 1 000.20
        assert january["groups"] == {
            "internal": 1000,
            "delivery": 2800,                                 # 2 000.25 of orders + 800
            "team": 39456,                                    # 31 000 + 5 000 + 1 234 + 2 222
            "ads": 6000,
            "store": 3000,
            "other": 1650,                                    # 1 500 + 100 + 50
            "writeoffs": 150,                                 # 350 gross, 200 undone
        }
        assert january["expenses"] == 54056                   # 54 056.45
        # 100 000.40 − 39 000.10 − 54 056.45, rounded once
        assert january["remainder"] == 6944
        assert (january["taxes"], january["investments"]) == (4000, 2500)
        assert january["after_taxes"] == 444                  # 6 943.85 − 6 500

    def test_its_stock_and_bank(self):
        january = months(F.assemble(quarter()))["2026-01"]
        assert january["stock"] == {
            "arrived": 12300,                                 # 10 000 + 2 000 + 300 net
            "arrived_estimated_share": 0.187,                 # (2 000 + 300) / 12 300
            "sold": 39000,
            "written_off": 150,
            "on_hand_end": 52001,
            "on_hand_change": 2001,                           # 52 000.50 − 50 000
            "paid_to_suppliers": 9000,
        }
        assert january["bank"] == {
            "inflow": 70001, "outflow": 65000, "net": 5001,
            "outflow_linked": 20000, "outflow_unlinked": 45000,
            "eur_inflow": 0, "eur_outflow": 120,
        }

    def test_an_incomplete_month_has_no_remainder(self):
        by = months(F.assemble(quarter()))
        february, march, april = by["2026-02"], by["2026-03"], by["2026-04"]
        assert (february["complete"], february["incomplete_reason"]) == (False, "low_salaries")
        assert (march["complete"], march["incomplete_reason"]) == (False, "no_salaries")
        assert (april["partial"], april["complete"], april["incomplete_reason"]) == (
            True, False, "partial")
        for month in (february, march, april):
            assert month["remainder"] is None and month["after_taxes"] is None
        # Everything else is still given.
        assert february["expenses"] == 900 + 14328 + 5000 + 40
        assert (february["taxes"], february["investments"]) == (0, 0)

    def test_a_month_without_receipts_or_a_snapshot(self):
        february = months(F.assemble(quarter()))["2026-02"]
        assert february["stock"]["arrived"] == 0
        assert february["stock"]["arrived_estimated_share"] is None
        assert february["stock"]["written_off"] == 40
        assert february["stock"]["on_hand_end"] is None
        march = months(F.assemble(quarter()))["2026-03"]
        assert march["stock"]["on_hand_end"] == 51000
        assert march["stock"]["on_hand_change"] is None      # February has no snapshot
        assert march["bank"]["inflow"] == 0                  # a quiet month, not an unknown one

    def test_the_rows_of_a_month(self):
        january = rows(months(F.assemble(quarter()))["2026-01"])
        assert january["order_delivery"] == {
            "key": "order_delivery", "type_id": None, "name": None, "group": "delivery",
            "amount": 2000, "prev_amount": 2500, "hidden": False, "missing": False,
            "last_month": None, "last_amount": None}
        assert january["t11"]["prev_amount"] == 700        # read from before the window
        assert january["t9"] == {
            "key": "t9", "type_id": 9, "name": "Pay", "group": "team",
            "amount": 31000, "prev_amount": 30000, "hidden": False, "missing": False,
            "last_month": None, "last_amount": None}
        assert (january["t99"]["group"], january["t99"]["name"]) == ("other", None)
        assert (january["untyped"]["group"], january["untyped"]["type_id"]) == ("other", None)
        assert {january[k]["group"] for k in ("t12", "t30", "t14")} == {
            "taxes", "investments", "suppliers"}
        # Nothing this month or the month before: no row.
        assert "t28" not in january and "t1" not in january

    def test_hidden_rows_carry_no_amount_and_no_order(self):
        by = months(F.assemble(quarter()))
        january = rows(by["2026-01"])
        assert (january["t27"]["amount"], january["t27"]["hidden"]) == (None, True)
        assert (january["t3"]["amount"], january["t3"]["hidden"]) == (None, True)
        team = [r["key"] for r in by["2026-01"]["types"] if r["group"] == "team"]
        assert team == ["t9", "t25", "t27", "t3"]           # shown by size, hidden by key

    def test_the_previous_amount_follows_the_previous_month_s_rule(self):
        february = rows(months(F.assemble(quarter()))["2026-02"])
        assert february["t9"]["amount"] is None and february["t9"]["prev_amount"] == 31000
        assert february["t25"]["amount"] is None and february["t25"]["prev_amount"] == 5000
        # Hidden in January, nothing in February: missing, and its amount still untold.
        assert february["t27"] == {
            "key": "t27", "type_id": 27, "name": "Content", "group": "team",
            "amount": 0, "prev_amount": None, "hidden": False, "missing": True,
            "last_month": "2026-01", "last_amount": None}

    def test_the_missing_rows(self):
        by = months(F.assemble(quarter()))
        february = rows(by["2026-02"])
        assert february["order_delivery"]["missing"] is True
        assert (february["order_delivery"]["last_month"],
                february["order_delivery"]["last_amount"]) == ("2026-01", 2000)
        assert february["t11"]["missing"] is True and february["t11"]["last_amount"] == 800
        assert february["t18"]["missing"] is False
        # Never in the month still going.
        assert not any(r["missing"] for r in by["2026-04"]["types"])
        assert rows(by["2026-04"])["t18"]["prev_amount"] == 5500

    def test_no_hidden_amount_is_anywhere_in_the_answer(self):
        text = json.dumps(F.assemble(quarter()))
        for amount in HIDDEN_AMOUNTS:
            assert not re.search(rf"(?<![\d.]){amount}(?![\d.])", text), amount

    def test_the_mapping_names_every_type_and_no_amount(self):
        mapping = F.assemble(quarter())["mapping"]
        assert all(set(m) == {"type_id", "name", "group"} for m in mapping)
        by_id = {m["type_id"]: m for m in mapping}
        assert by_id[1] == {"type_id": 1, "name": "Courier", "group": "delivery"}
        assert by_id[99] == {"type_id": 99, "name": None, "group": "other"}
        groups = [m["group"] for m in mapping]
        assert groups == sorted(groups, key=F.ROW_GROUPS.index)


class TestWhatNobodyCanKnowIsNull:
    def test_a_journal_never_imported(self):
        answer = F.assemble(quarter(imports={
            F.STOCK_TABLE: GOOD, F.BANK_TABLE: GOOD,
            F.ORDER_EXPENSES_TABLE: F.ImportState(LAST_OK, 0, LAST_OK)}))
        january = months(answer)["2026-01"]
        assert (january["complete"], january["incomplete_reason"]) == (False, "no_salaries")
        for group in ("delivery", "team", "ads", "store", "other"):
            assert january["groups"][group] is None
        assert january["groups"]["internal"] == 1000 and january["groups"]["writeoffs"] == 150
        assert january["expenses"] is None and january["remainder"] is None
        assert january["taxes"] is None and january["stock"]["paid_to_suppliers"] is None
        assert [r["key"] for r in january["types"]] == ["order_delivery"]
        assert answer["freshness"]["journal"] is None
        assert answer["imports"]["journal"] == {"last_ok_at": None, "failing": False}
        assert answer["mapping"] and 99 not in {m["type_id"] for m in answer["mapping"]}

    def test_a_warehouse_never_imported(self):
        answer = F.assemble(quarter(imports={
            F.JOURNAL_TABLE: GOOD, F.BANK_TABLE: GOOD,
            F.ORDER_EXPENSES_TABLE: F.ImportState(LAST_OK, 0, LAST_OK)}))
        january = months(answer)["2026-01"]
        assert january["groups"]["writeoffs"] is None
        assert january["expenses"] is None and january["remainder"] is None
        assert january["stock"]["arrived"] is None
        assert january["stock"]["arrived_estimated_share"] is None
        assert january["stock"]["written_off"] is None
        assert january["stock"]["sold"] == 39000             # /margin's, not the warehouse's
        assert january["stock"]["on_hand_end"] == 52001      # the snapshots are not its either
        assert answer["freshness"]["stock"] is None

    def test_a_bank_never_imported(self):
        answer = F.assemble(quarter(imports={
            F.JOURNAL_TABLE: GOOD, F.STOCK_TABLE: GOOD,
            F.ORDER_EXPENSES_TABLE: F.ImportState(LAST_OK, 0, LAST_OK)}))
        assert set(months(answer)["2026-01"]["bank"].values()) == {None}
        assert months(answer)["2026-01"]["remainder"] == 6944
        assert answer["freshness"]["bank"] is None

    def test_order_expenses_without_their_history(self):
        answer = F.assemble(quarter(imports={
            F.JOURNAL_TABLE: GOOD, F.STOCK_TABLE: GOOD, F.BANK_TABLE: GOOD,
            F.ORDER_EXPENSES_TABLE: F.ImportState(LAST_OK, 0, None)}))
        january = months(answer)["2026-01"]
        assert january["groups"]["delivery"] is None
        assert january["expenses"] is None and january["remainder"] is None
        assert rows(january)["order_delivery"]["amount"] is None
        assert rows(january)["order_delivery"]["missing"] is False
