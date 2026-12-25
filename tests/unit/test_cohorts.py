"""Which months of a cohort a figure may count (`core.cohorts`).

On the day these ask, 2026-12-25, November's cohort has its M1 (December)
running and October's has its M1 (November) over. The tab read the two alike
until that day: a December with six days left stood in every average and in the
trend, and each cohort's lifetime value was carried to the horizon, through
months that had not come. The customers and their money are invented.
"""
from __future__ import annotations

from datetime import date

import pytest

from core.cohorts import (
    Cohort, average_by_month, cohort_insights, lifetime_value, running_month,
)

TODAY = date(2026, 12, 25)


def _cohort(month: str, size: int = 100, retention=(), revenue=(), today: date = TODAY) -> Cohort:
    """Its figures from M0 on; None in a tuple is a month without a row."""
    def by_month(values):
        return {m: v for m, v in enumerate(values) if v is not None}

    return Cohort(month=month, size=size, running=running_month(month, today),
                  retention=by_month(retention), revenue_retention=by_month(retention),
                  revenue=by_month(revenue))


class TestTheRunningMonth:
    @pytest.mark.parametrize("cohort,today,index", [
        ("2026-12", date(2026, 12, 25), 0),     # its own first month
        ("2026-11", date(2026, 12, 25), 1),
        ("2026-11", date(2026, 12, 31), 1),     # to the month's last day
        ("2026-11", date(2027, 1, 1), 2),       # and over the year's end
        ("2025-12", date(2026, 12, 25), 12),
    ])
    def test_it_is_counted_in_calendar_months(self, cohort, today, index):
        assert running_month(cohort, today) == index

    def test_it_is_named_only_inside_the_horizon(self):
        assert _cohort("2026-06").partial_month(6) == 6
        assert _cohort("2026-05").partial_month(6) is None

    def test_a_month_to_come_has_no_figure_and_an_empty_one_is_nobody(self):
        """September: M1 is over and nobody came back, M3 is running, M4 has
        not begun."""
        c = _cohort("2026-09", retention=(100.0, None, 5.0, 1.0))
        assert c.figures("retention", 5) == [100.0, 0.0, 5.0, 1.0, None, None]

    def test_a_share_the_store_could_not_compute_stays_missing(self):
        c = Cohort(month="2026-09", size=3, running=3, revenue_retention={0: None})
        assert c.figure("revenue_retention", 0) is None

    def test_only_a_month_that_is_over_is_finished(self):
        c = _cohort("2026-10", retention=(100.0, 6.0, 1.0))
        assert [c.finished("retention", m) for m in range(4)] == [100.0, 6.0, None, None]


class TestTheAverages:
    def test_the_running_month_is_in_none(self):
        """November's M1 is 1 % after 24 days; the average is October's and
        September's alone, weighted by size. Mutation: count a cohort's running
        month in `finished` and M1 is 5.3."""
        cohorts = [_cohort("2026-09", 100, (100.0, 9.0, 6.0, 1.0)),
                   _cohort("2026-10", 300, (100.0, 7.0, 1.0)),
                   _cohort("2026-11", 200, (100.0, 1.0))]
        assert average_by_month(cohorts, "retention", 6) == {0: 100.0, 1: 7.5, 2: 6.0}

    def test_a_finished_month_with_nobody_counts_as_nobody(self):
        """Mutation: skip a month without a row, as the tab did — M1 is 8.0."""
        cohorts = [_cohort("2026-09", 100, (100.0, None)),
                   _cohort("2026-10", 100, (100.0, 8.0))]
        assert average_by_month(cohorts, "retention", 1)[1] == 4.0


def _year(m1_by_month) -> list:
    return [_cohort(month, 100, (100.0, m1, m1 - 1, m1 - 2)) for month, m1 in m1_by_month]


class TestTheInsights:
    def _of(self, cohorts, horizon=6):
        return cohort_insights(cohorts, average_by_month(cohorts, "retention", horizon))

    def test_the_trend_compares_finished_months(self):
        """The three newest whose M1 is over are August to October. Mutation:
        take November's December in and the change is -3.7, a decline made of
        the days the month has left."""
        cohorts = _year([("2026-05", 10.0), ("2026-06", 10.0), ("2026-07", 10.0),
                         ("2026-08", 9.0), ("2026-09", 9.0), ("2026-10", 9.0),
                         ("2026-11", 1.0)])
        assert self._of(cohorts)["retentionTrend"] == {
            "recentM1": 9.0, "olderM1": 10.0, "delta": -1.0, "direction": "declining"}

    def test_three_cohorts_are_no_trend(self):
        cohorts = _year([("2026-08", 9.0), ("2026-09", 5.0), ("2026-10", 4.0), ("2026-11", 1.0)])
        assert self._of(cohorts)["retentionTrend"] is None

    def test_a_cohort_too_young_for_its_m3_is_not_the_best_by_its_m1_alone(self):
        """July: 10 % then 8 % in M3, a score of 9.2. October has no M3 yet and
        its M1 is 9.5. Mutation: score it on M1 alone and it is the best."""
        cohorts = _year([("2026-07", 10.0), ("2026-08", 9.0)]) + [
            _cohort("2026-10", 100, (100.0, 9.5, 3.0))]
        quality = self._of(cohorts)["cohortQualityTrend"]
        assert quality["bestCohort"] == {"month": "2026-07", "score": 9.2}
        assert quality["worstCohort"] == {"month": "2026-08", "score": 8.2}

    def test_when_none_has_an_m3_they_are_scored_on_m1(self):
        cohorts = [_cohort("2026-09", 100, (100.0, 7.0, 6.0, 1.0)),
                   _cohort("2026-10", 100, (100.0, 9.0, 1.0))]
        assert self._of(cohorts)["cohortQualityTrend"]["bestCohort"] == {
            "month": "2026-10", "score": 9.0}

    def test_the_only_cohort_with_an_m3_is_not_the_best_of_one(self):
        """August alone has its M3 over, so both are scored on M1. Mutation:
        score on whatever M3 there is and August is the best, of itself."""
        cohorts = [_cohort("2026-08", 100, (100.0, 7.0, 6.0, 5.0, 1.0)),
                   _cohort("2026-09", 100, (100.0, 9.0, 6.0, 1.0))]
        quality = self._of(cohorts)["cohortQualityTrend"]
        assert quality["bestCohort"] == {"month": "2026-09", "score": 9.0}
        assert self._of(cohorts[:1])["cohortQualityTrend"] is None

    def test_a_month_past_the_horizon_is_in_no_score(self):
        """Asked through M2, the store brings no M3. Mutation: read it as a
        month nobody bought in and the best scores 6.0, on M1 alone."""
        cohorts = [_cohort("2026-06", 100, (100.0, 10.0, 8.0)),
                   _cohort("2026-07", 100, (100.0, 8.0, 7.0))]
        assert self._of(cohorts, horizon=2)["cohortQualityTrend"]["bestCohort"] == {
            "month": "2026-06", "score": 10.0}

    def test_the_potential_leaves_the_running_month_out(self):
        """September kept 10 of 100 at ₴1 000 each, October 5 of 100: five more
        customers at the average ₴1 000, over two cohorts. November's December
        would add nine more. Mutation: read `figure` instead of `finished`."""
        cohorts = [_cohort("2026-09", 100, (100.0, 10.0), (50_000, 10_000)),
                   _cohort("2026-10", 100, (100.0, 5.0), (50_000, 5_000)),
                   _cohort("2026-11", 100, (100.0, 1.0), (50_000, 1_000))]
        assert self._of(cohorts)["revenueImpact"] == {
            "bestM1": 10.0, "potentialExtraCustomers": 5,
            "potentialExtraRevenue": 5000.0, "monthlyPotential": 2500.0}

    def test_the_slower_decay_carries_its_own_average_and_the_last_months(self):
        """8, 5, 4.5, 4: a step of three points, then small ones from M3 on."""
        decay = self._of([_cohort("2026-07", 100, (100.0, 8.0, 5.0, 4.5, 4.0, 0.1))])["decayAnalysis"]
        assert decay == {
            "halfLifeMonth": 4, "stabilizationMonth": 3, "stabilizationRetention": 4.5,
            "terminalMonth": 4, "terminalRetention": 4.0, "m1ToM3Drop": 3.5}

    def test_a_big_step_later_is_no_slowing(self):
        """8, 7.5, 4, 3.8: M2 is a small step and M3 a large one after it."""
        decay = self._of([_cohort("2026-07", 100, (100.0, 8.0, 7.5, 4.0, 3.8, 0.1))])["decayAnalysis"]
        assert decay["stabilizationMonth"] == 4

    def test_months_nobody_has_lived_do_not_halve_the_retention(self):
        """Two months are over and six are asked for. Mutation: read a month
        without an average as 0 and the half-life is M3."""
        decay = self._of([_cohort("2026-09", 100, (100.0, 8.0, 7.0, 0.1))])["decayAnalysis"]
        assert (decay["halfLifeMonth"], decay["terminalMonth"], decay["m1ToM3Drop"]) == (None, 2, None)

    def test_one_month_over_is_no_fall(self):
        """October has its M1 behind it and no M2. Mutation: answer for it and
        the page says "not halved by M1", a sign of loyalty made of one month."""
        assert self._of([_cohort("2026-10", 100, (100.0, 11.1, 3.0))])["decayAnalysis"] is None

    def test_with_nothing_over_there_is_nothing_to_say(self):
        assert self._of([_cohort("2026-12", 40, (100.0,))]) == {
            "retentionTrend": None, "cohortQualityTrend": None,
            "revenueImpact": None, "decayAnalysis": None}
        assert self._of([])["decayAnalysis"] is None


class TestTheLifetimeValue:
    def test_no_cohort_is_carried_through_a_month_to_come(self):
        """October has lived M0 and M1. Mutation: fill to the horizon and its
        line runs flat to M3."""
        answer = lifetime_value([_cohort("2026-10", 10, revenue=(5000, 1000, 900))], 3)
        assert answer["cohorts"] == [{
            "month": "2026-10", "customerCount": 10,
            "cumulativeRevenue": [5000, 6000], "avgLTV": 600.0}]

    def test_the_average_is_over_the_cohorts_that_lived_it(self):
        """Through M2: August ₴900 a customer, September ₴600, 100 and 300
        people. October, dearer in two months than either in three, is on the
        chart and in neither figure."""
        cohorts = [_cohort("2026-08", 100, revenue=(70_000, 10_000, 10_000, 5_000)),
                   _cohort("2026-09", 300, revenue=(150_000, 15_000, 15_000)),
                   _cohort("2026-10", 100, revenue=(95_000, 5_000)),
                   _cohort("2026-12", 100, revenue=(99_000,))]
        answer = lifetime_value(cohorts, 2)
        assert answer["summary"] == {
            "avgLTV": 675.0, "throughMonth": 2, "cohortsCompared": 2,
            "bestCohort": "2026-08", "bestCohortLTV": 900.0}
        assert [(c["month"], len(c["cumulativeRevenue"]), c["avgLTV"]) for c in answer["cohorts"]] == [
            ("2026-12", 0, None), ("2026-10", 2, 1000.0), ("2026-09", 3, 600.0), ("2026-08", 3, 900.0)]

    def test_when_none_is_as_old_as_the_horizon_the_oldest_sets_it(self):
        """And is compared with nobody: October stands at ₴950 after two months
        to September's ₴600 after three. Mutation: name a best of one and it is
        September."""
        cohorts = [_cohort("2026-09", 100, revenue=(50_000, None, 10_000)),
                   _cohort("2026-10", 100, revenue=(90_000, 5_000))]
        assert lifetime_value(cohorts, 12)["summary"] == {
            "avgLTV": 600.0, "throughMonth": 2, "cohortsCompared": 1,
            "bestCohort": None, "bestCohortLTV": None}

    def test_with_no_finished_month_there_is_no_average(self):
        for cohorts in ([], [_cohort("2026-12", 40, revenue=(9_000,))]):
            assert lifetime_value(cohorts, 6)["summary"] == {
                "avgLTV": None, "throughMonth": None, "cohortsCompared": 0,
                "bestCohort": None, "bestCohortLTV": None}
