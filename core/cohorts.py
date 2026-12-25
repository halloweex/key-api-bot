"""Which months of a customer cohort exist, and which ones a figure may count.

A cohort is the customers whose first order fell in one calendar month, M0;
Mn is the n-th month after it. On any day one month of each cohort is still
running (M0 itself for this month's cohort) and every later one has not begun.
Until 2026-12-25 the cohort tab told these apart from a month that is over in
no figure it drew:

* the running month stood in the averages, in the trend and beside the best
  cohort, so the newest cohorts looked worse than the old ones for as long as
  their month had days left;
* a cohort's lifetime value was carried through months still to come, and the
  average counted those cohorts as if they had lived them;
* a month that was over and in which nobody bought was left out of the
  average instead of counting as nobody.

So here a month that has not begun is None (the page's dash), the running one
carries its figure so far and is named (`partial_month`), and a finished month
without a row is 0. Averages, comparisons and the best cohort read finished
months only.

Pure: `CustomersMixin` asks the store, this counts, the page draws. `today` is
Kyiv's day, the one the queries' own windows are cut by.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

# A step between two months smaller than this is "slower" (percentage points).
SLOWER_DECAY_PP = 2
# A change of M1 smaller than this is no change (percentage points).
STABLE_TREND_PP = 1
# The trend compares this many newest cohorts with as many oldest ones, and
# says nothing while there are fewer than `TREND_NEEDS_COHORTS` to choose from.
TREND_COHORTS = 3
TREND_NEEDS_COHORTS = 4


def running_month(cohort: str, today: date) -> int:
    """The index of the cohort's month that is running today: how many whole
    calendar months lie between 'YYYY-MM' and today's month."""
    return (today.year - int(cohort[:4])) * 12 + today.month - int(cohort[5:7])


@dataclass(frozen=True)
class Cohort:
    """One cohort as the store answered it: its figures by month index, a
    month nobody bought in having no entry."""

    month: str                                      # 'YYYY-MM'
    size: int
    running: int                                    # `running_month`
    retention: Mapping[int, Optional[float]] = field(default_factory=dict)
    revenue_retention: Mapping[int, Optional[float]] = field(default_factory=dict)
    revenue: Mapping[int, float] = field(default_factory=dict)

    def partial_month(self, horizon: int) -> Optional[int]:
        """The month still running, when it is one of M0 … M`horizon`."""
        return self.running if self.running <= horizon else None

    def figure(self, of: str, month: int) -> Optional[float]:
        """The figure of one month: None before the month begins, 0 where it
        has begun and nobody bought. One the store could not compute (a share
        of no first-month revenue) stays None."""
        if month > self.running:
            return None
        values: Mapping[int, Optional[float]] = getattr(self, of)
        return values[month] if month in values else 0.0

    def finished(self, of: str, month: int) -> Optional[float]:
        """`figure`, for a month that is over; None for any other."""
        return self.figure(of, month) if month < self.running else None

    def figures(self, of: str, horizon: int) -> List[Optional[float]]:
        return [self.figure(of, m) for m in range(horizon + 1)]


def _weighted(cohorts: Sequence[Cohort], of: str, month: int) -> Optional[float]:
    """The cohorts' average for one month, weighted by size, over those for
    which the month is over. None when it is over for none."""
    total = weight = 0.0
    for c in cohorts:
        value = c.finished(of, month)
        if value is not None:
            total += float(value) * c.size
            weight += c.size
    return round(total / weight, 1) if weight > 0 else None


def average_by_month(cohorts: Sequence[Cohort], of: str, horizon: int) -> Dict[int, float]:
    """Month index → the weighted average. A month that is over for no cohort
    has no entry."""
    averages = {m: _weighted(cohorts, of, m) for m in range(horizon + 1)}
    return {m: v for m, v in averages.items() if v is not None}


# ─── What the tab says in words ──────────────────────────────────────────────

def _trend(cohorts: Sequence[Cohort]) -> Optional[Dict[str, Any]]:
    """M1 of the newest cohorts whose M1 is over against the oldest ones'."""
    known = [c for c in cohorts if c.finished("retention", 1) is not None]
    if len(known) < TREND_NEEDS_COHORTS:
        return None
    recent = _weighted(known[-TREND_COHORTS:], "retention", 1)
    older = _weighted(known[:TREND_COHORTS], "retention", 1)
    if recent is None or older is None:
        return None
    delta = round(recent - older, 1)
    direction = ("stable" if abs(delta) < STABLE_TREND_PP
                 else "improving" if delta > 0 else "declining")
    return {"recentM1": recent, "olderM1": older, "delta": delta, "direction": direction}


def _quality(cohorts: Sequence[Cohort], average: Mapping[int, float]) -> Optional[Dict[str, Any]]:
    """Cohorts scored 60 % on M1 and 40 % on M3, all on the same months: M3
    usually runs below M1, so a cohort too young for its M3 and scored on M1
    alone would be measured on an easier scale. When M3 is over for fewer than
    two of them, or past the horizon asked for (no entry in `average`), they
    are all scored on M1. The best of one is no best: None."""
    known = [(c.month, c.finished("retention", 1), c.finished("retention", 3)) for c in cohorts]
    scores = [(month, round(0.6 * float(m1) + 0.4 * float(m3), 1))
              for month, m1, m3 in known if m1 is not None and m3 is not None]
    if len(scores) < 2 or 3 not in average:
        scores = [(month, round(float(m1), 1)) for month, m1, _m3 in known if m1 is not None]
    if len(scores) < 2:
        return None
    best = max(scores, key=lambda s: s[1])
    worst = min(scores, key=lambda s: s[1])
    return {
        "bestCohort": {"month": best[0], "score": best[1]},
        "worstCohort": {"month": worst[0], "score": worst[1]},
        "latestScore": scores[-1][1],
        "avgScore": round(sum(s for _m, s in scores) / len(scores), 1),
    }


def _revenue_impact(cohorts: Sequence[Cohort]) -> Optional[Dict[str, Any]]:
    """What the cohorts would have brought in their M1 had each kept as many
    customers as the best one, at the average M1 revenue of a customer who
    returned."""
    known: List[Tuple[Cohort, float]] = [
        (c, float(m1)) for c in cohorts
        if c.size > 0 and (m1 := c.finished("retention", 1)) is not None]
    if not known:
        return None
    best = max(m1 for _c, m1 in known)
    extra = sum(c.size * (best - m1) / 100 for c, m1 in known)
    returned = sum(round(c.size * m1 / 100) for c, m1 in known)
    revenue = sum(float(c.finished("revenue", 1) or 0) for c, _m1 in known)
    potential = round(extra * (revenue / returned if returned > 0 else 0), 2)
    return {
        "bestM1": best,
        "potentialExtraCustomers": round(extra),
        "potentialExtraRevenue": potential,
        "monthlyPotential": round(potential / len(known), 2),
    }


def _decay(average: Mapping[int, float]) -> Optional[Dict[str, Any]]:
    """How the average falls from M1 on, over the months that have one. With
    M1 alone there is no fall to speak of."""
    m1, m3 = average.get(1), average.get(3)
    last = max(average, default=0)
    if m1 is None or last < 2:
        return None
    later = range(2, last + 1)
    half_life = next((m for m in later if m1 > 0 and average[m] <= m1 / 2), None)
    slower = next((m for m in later
                   if all(average[k - 1] - average[k] < SLOWER_DECAY_PP
                          for k in range(m, last + 1))), None)
    return {
        "halfLifeMonth": half_life,
        # The month from which every step down is a small one, with its own
        # average, and the last month there is, with its: two figures of two
        # months. The page used to print the last one's beside the first
        # one's name.
        "stabilizationMonth": slower,
        "stabilizationRetention": average[slower] if slower is not None else None,
        "terminalMonth": last,
        "terminalRetention": average[last],
        "m1ToM3Drop": round(m1 - m3, 1) if m3 is not None else None,
    }


def cohort_insights(cohorts: Sequence[Cohort], average: Mapping[int, float]) -> Dict[str, Any]:
    """The four cards under the matrix. `cohorts` oldest first, `average` their
    customer retention by month (`average_by_month`)."""
    return {
        "retentionTrend": _trend(cohorts),
        "cohortQualityTrend": _quality(cohorts, average),
        "revenueImpact": _revenue_impact(cohorts),
        "decayAnalysis": _decay(average),
    }


# ─── Lifetime value ──────────────────────────────────────────────────────────

def lifetime_value(cohorts: Sequence[Cohort], horizon: int) -> Dict[str, Any]:
    """Each cohort's cumulative revenue over its finished months, and the
    average customer's over the cohorts that have lived as long as the
    comparison asks.

    The comparison is through M`horizon`, or, when no cohort is that old,
    through the last month any of them has finished: `throughMonth`, said
    beside the average with how many cohorts it is of. A cohort younger than
    that is on the chart as far as it has lived, and in neither figure. Of one
    cohort alone there is an average and no best. The answer lists the cohorts
    newest first."""
    lived: Dict[str, List[float]] = {}
    for c in cohorts:
        total, cumulative = 0.0, []
        for m in range(min(c.running, horizon + 1)):
            total += float(c.finished("revenue", m) or 0)
            cumulative.append(round(total, 2))
        lived[c.month] = cumulative

    through = max((len(v) for v in lived.values()), default=0) - 1
    compared = [(c, lived[c.month][through]) for c in cohorts
                if c.size > 0 and 0 <= through < len(lived[c.month])]
    people = sum(c.size for c, _total in compared)
    best = max(compared, key=lambda ct: ct[1] / ct[0].size) if len(compared) > 1 else None

    def per_customer(c: Cohort) -> Optional[float]:
        values = lived[c.month]
        return round(values[-1] / c.size, 2) if values and c.size > 0 else None

    return {
        "cohorts": [
            {
                "month": c.month,
                "customerCount": c.size,
                "cumulativeRevenue": lived[c.month],
                "avgLTV": per_customer(c),
            }
            for c in sorted(cohorts, key=lambda c: c.month, reverse=True)
        ],
        "summary": {
            "avgLTV": round(sum(t for _c, t in compared) / people, 2) if people else None,
            "throughMonth": through if compared else None,
            "cohortsCompared": len(compared),
            "bestCohort": best[0].month if best else None,
            "bestCohortLTV": round(best[1] / best[0].size, 2) if best else None,
        },
    }
