"""DuckDBStore customer insights methods."""
from __future__ import annotations

import json
import logging
import math
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta
from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Optional, Dict, Any, List, Sequence, Tuple, Union, cast
from zoneinfo import ZoneInfo

from core import read_fallback
from core.duckdb_constants import DISPLAY_TIMEZONE, brand_where
from core.filters import by_month

if TYPE_CHECKING:  # pragma: no cover — the annotation's name, no import cycle
    from core.repositories.revenue import RevenueMixin

logger = logging.getLogger(__name__)


class DlrEventRebound(Exception):
    """A delivery callback named a different message than its event id first did.

    The gateway's signature covers the event id alone, so this is the only
    thing that separates a genuine report from a captured (id, signature) pair
    aimed at somebody else's message. It is raised rather than returned so a
    caller that has not thought about it fails loudly instead of writing.
    """

    def __init__(self, event_id: str, bound_message_id: str, message_id: str):
        super().__init__(
            f"event {event_id} first reported on message {bound_message_id}, "
            f"now claims {message_id}"
        )
        self.event_id = event_id
        self.bound_message_id = bound_message_id
        self.message_id = message_id


def _norm_cdf(x: float) -> float:
    """Standard normal CDF, via erf — avoids pulling scipy in for one number."""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


# Purchases an arm needs before any verdict is worth printing.
#
# The interval arithmetic below stays defined at zero purchases, but "defined"
# is not "informative": a control that has not bought yet carries almost no
# information about the rate it will settle at, and the first day of a campaign
# always looks like that. Five is the usual floor for a normal approximation to
# a count, and it is the point below which the interval is driven by the prior
# baked into the correction rather than by anything observed.
MIN_EVENTS_FOR_VERDICT = 5


def _compare_groups(
    target: Dict[str, Any], holdout: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """
    Compare a messaged group against its control.

    Returns the difference in conversion rate with a 95% interval and a
    two-sided p-value, plus incremental revenue and margin per contact. The
    interval is the point of the exercise: with a 10% holdout the control is
    small, so a difference that looks large can still be indistinguishable
    from noise, and the interval says so where a bare percentage would not.

    The interval is Agresti-Caffo, not Wald. Wald's standard error is
    ``sqrt(p_t(1-p_t)/n_t + p_h(1-p_h)/n_h)``, which contributes exactly zero
    variance from an arm where nobody has bought — it asserts that arm's rate
    is known to be precisely 0%. On the first real campaign that turned two
    tiers with empty control groups into "effect proven" within a day of
    sending, one of them at p = 0.0. With 162 people and no purchases the true
    rate can still be anything up to about 1.85% (the rule of three), which
    was the entire measured lift. Adding one success and one failure to each
    arm before forming the interval removes the collapse and has better
    coverage than Wald at every sample size worth caring about.

    The p-value is the pooled (score) test rather than Wald's, for the same
    reason: pooling the two arms keeps the standard error away from zero when
    one of them has no events.

    ``significant`` additionally requires ``MIN_EVENTS_FOR_VERDICT`` purchases
    in *both* arms. Widening the interval alone is not enough — at one purchase
    in a control of 646 the interval still clears zero, and the honest reading
    of that is "too early", not "proven".

    Returns None when either group is empty — there is nothing to compare.
    """
    t_n, h_n = target["contacts"], holdout["contacts"]
    if not t_n or not h_n:
        return None

    t_x, h_x = target["converted"], holdout["converted"]
    p_t, p_h = t_x / t_n, h_x / h_n
    diff = p_t - p_h

    # Agresti-Caffo: +1 success and +1 failure per arm, then an ordinary Wald
    # interval on the adjusted proportions. The point estimate stays the raw
    # difference — only the interval is adjusted.
    a_t, a_h = (t_x + 1) / (t_n + 2), (h_x + 1) / (h_n + 2)
    se_ac = math.sqrt(
        a_t * (1 - a_t) / (t_n + 2) + a_h * (1 - a_h) / (h_n + 2)
    )
    centre = a_t - a_h
    lo, hi = centre - 1.96 * se_ac, centre + 1.96 * se_ac

    p_pooled = (t_x + h_x) / (t_n + h_n)
    se_pooled = math.sqrt(p_pooled * (1 - p_pooled) * (1 / t_n + 1 / h_n))
    z = diff / se_pooled if se_pooled > 0 else 0.0
    p_value = 2 * (1 - _norm_cdf(abs(z)))

    enough_events = min(t_x, h_x) >= MIN_EVENTS_FOR_VERDICT

    rev_per_contact = target["revenue"] / t_n - holdout["revenue"] / h_n
    margin_per_contact = target["margin"] / t_n - holdout["margin"] / h_n

    return {
        "conversionTarget": round(100 * p_t, 2),
        "conversionHoldout": round(100 * p_h, 2),
        "liftPp": round(100 * diff, 2),
        "liftRelativePct": round(100 * diff / p_h, 1) if p_h > 0 else None,
        "ci95Pp": [round(100 * lo, 2), round(100 * hi, 2)],
        "pValue": round(p_value, 4),
        # The honest headline: if the interval spans zero, the campaign has
        # not been shown to have done anything, whatever the raw rates say —
        # and below the event floor there is nothing to say either way.
        "significant": enough_events and (lo > 0 or hi < 0),
        # Why a verdict is or is not being offered, so the page can say
        # "too early" instead of the much stronger "no effect".
        "verdictReady": enough_events,
        "eventsTarget": t_x,
        "eventsHoldout": h_x,
        "minEvents": MIN_EVENTS_FOR_VERDICT,
        "incrementalRevenuePerContact": round(rev_per_contact, 2),
        "incrementalMarginPerContact": round(margin_per_contact, 2),
        "incrementalRevenueTotal": round(rev_per_contact * t_n, 2),
        "incrementalMarginTotal": round(margin_per_contact * t_n, 2),
    }

from core.sms_holdout import assign_arm
from core.sms_refusals import SmsCampaignRefused
from core.sql_dialect import (
    AT_RISK_TYPES, CLICKHOUSE_ANALYTICS, COHORT_LTV_TYPES,
    COHORT_RETENTION_TYPES, DAYS_TO_SECOND_TYPES,
    ENHANCED_RETENTION_TYPES, at_risk_customers_select,
    cohort_ltv_select, cohort_retention_select, days_to_second_purchase_select,
    enhanced_cohort_retention_select,
)
from core.sql_dialect import (
    POSTGRES, SMS_REJECTED_STATUSES, SMS_UNREACHABLE_AFTER_CAMPAIGNS,
    TODAY_IN_KYIV, numbered,
)

# The numbers the gateway rejected in two campaigns, as the audience query
# reads them (`sql_dialect.SMS_REJECTED_STATUSES`) — here for the follow-up's
# roster, which is read straight off the members table.
_REJECTED_NUMBERS_SQL = (
    "SELECT phone AS rejected_phone FROM {members} WHERE delivery_status IN ("
    + ", ".join(f"'{s}'" for s in SMS_REJECTED_STATUSES)
    + f") GROUP BY phone HAVING COUNT(DISTINCT campaign) >= {int(SMS_UNREACHABLE_AFTER_CAMPAIGNS)}"
)

# Tier cut-offs per LTV basis for get_sms_segments.
#
# The margin figures are calibrated so each tier selects roughly the same
# share of the base as its revenue counterpart (blended margin runs ~54%):
# on current data revenue >=10000/5000 picks 1325/3108 customers, margin
# >=5500/2750 picks 1346/3149. Switching basis therefore re-ranks who lands
# in a tier without silently resizing it.
SMS_LTV_BASES = ("revenue", "margin")

SMS_TIER_DEFAULTS = {
    "revenue": {"vip": 10000.0, "core": 5000.0},
    "margin": {"vip": 5500.0, "core": 2750.0},
}


# How a campaign's audience is split into arms.
#
# `rfm` is the historical behaviour: three tiers by lifetime value and order
# count, and anyone who falls in none of them is dropped. It answers "who is
# worth what", which is the right question for a blanket offer and the wrong
# one for "everybody who bought this brand" — under `rfm` half of that audience
# would silently fall out for being a one-order buyer past the reactivation
# window.
#
# `single` puts everyone the filters kept into one arm named ALL. One arm is
# also the only honest split for a small cohort: three arms of 200 measure
# nothing at all.
SMS_GROUPINGS = ("rfm", "single")

# How long a sent campaign keeps its people away from another one.
#
# A second campaign under another name used to be free to reach the same
# phones an hour after the first — and worse, to reach the first one's control
# group, which is the only baseline that campaign will ever have. The holdout
# is drawn per (buyer, campaign name), so two campaigns over the same audience
# withhold different people: every second campaign messaged about a tenth of
# the first one's control. A day covers the window in which one campaign's
# effect is still being read off the next morning's orders. A constant, not an
# environment variable, because it is a rule about measurement and not about a
# deployment.
SMS_RECENT_CAMPAIGN_HOURS = 24

# Where a follow-up names the campaign it follows, inside the stored criteria.
#
# A key in the JSON snapshot rather than a column: `criteria` is already the
# record of how a roster was chosen, and "the people campaign X reached" is
# exactly that. A column would cost a revision — which locks every older image
# out of the database — and a DuckDB twin, for one string read by two queries.
FOLLOW_UP_KEY = "followUpOf"


def follow_up_root(criteria: Dict[str, Any]) -> Optional[str]:
    """The campaign a frozen campaign follows up, or None for a campaign of its own."""
    value = criteria.get(FOLLOW_UP_KEY) if isinstance(criteria, dict) else None
    return value if isinstance(value, str) and value else None

# Audiences that ship with the page.
#
# The first one is the cohort every campaign before 2026-08 was sent to,
# written down: a 270-day window, three value tiers, 10% withheld. It was a
# set of defaults nobody could see or name, which made "the usual list" a
# thing only the code knew. Naming it costs nothing and makes the alternative
# — a filtered audience — an obvious choice rather than an unknown one.
BUILTIN_AUDIENCE_PRESETS: Dict[str, Dict[str, Any]] = {
    "RFM tiers": {
        "grouping": "rfm",
        "ltvBasis": "margin",
        "maxRecencyDays": 270,
        "coreMinOrders": 2,
        "reactivationMaxRecency": 120,
        "salesType": "retail",
        "holdoutPct": 10,
        "filters": {},
    },
    "Everyone reachable": {
        "grouping": "single",
        "ltvBasis": "margin",
        "maxRecencyDays": 270,
        "salesType": "retail",
        "holdoutPct": 20,
        "filters": {},
    },
}

SINGLE_GROUP_NAME = "ALL"

# How many groups one audience may OR together. Each group adds a flag to the
# query and a count to the preview; five is more than any campaign so far has
# needed, and a bound written down is cheaper than a slow query found later.
MAX_AUDIENCE_GROUPS = 5

# The base window a group gets when nobody set one: the cohort every campaign
# before 2026-08 was sent to.
DEFAULT_WINDOW_DAYS = 270


@dataclass(frozen=True)
class SmsAudienceFilters:
    """Who the campaign is for, beyond the tier rules.

    Every field is optional and an unset field is not a predicate — an empty
    filter set has to select exactly what the page selected before this
    existed, or every past campaign becomes unreproducible.

    Two families, and they read the customer differently:

    * aggregate — recency, order count, lifetime value, average order, when
      they first bought. Computed over the customer's whole history, so they
      narrow *who* is in the audience without changing what anyone is worth.
    * content — brand, category, source, promocode, optionally inside a
      window. These ask whether the customer ever bought a particular thing,
      as an EXISTS over their orders. Deliberately not a join: filtering the
      line items would recompute LTV from the matching lines alone, and a
      customer's value is not "what they spent on this brand".
    """

    recency_min_days: Optional[int] = None
    recency_max_days: Optional[int] = None
    orders_min: Optional[int] = None
    orders_max: Optional[int] = None
    ltv_min: Optional[float] = None
    ltv_max: Optional[float] = None
    aov_min: Optional[float] = None
    aov_max: Optional[float] = None
    first_order_from: Optional[date] = None
    first_order_to: Optional[date] = None
    cities: Sequence[str] = ()
    # Inferred gender, and an AGGREGATE filter: it is a property of the person,
    # not of anything they bought, so it narrows who is in the audience without
    # touching what anyone is worth. The content family is an EXISTS over order
    # lines and this is not that.
    genders: Sequence[str] = ()
    # How far to trust the inference. The classifier's own measurement is why
    # this exists rather than being hardcoded: on the gold set every false male
    # it produces comes from one layer, and that layer is the only one emitting
    # `medium`. A campaign that spends money can demand `high`; a dashboard
    # tile can take everything.
    gender_min_confidence: Optional[str] = None
    brands: Sequence[str] = ()
    category_ids: Sequence[int] = ()
    source_ids: Sequence[int] = ()
    promocode: Optional[str] = None
    bought_within_days: Optional[int] = None
    # Orders in a period: between `period_orders_min` and `period_orders_max`
    # orders dated inside it. The period is a date range — `period_from`,
    # `period_to`, or both, each edge inclusive — or the last `period_days`
    # days. Not `orders_min`, which counts the whole history — "two purchases
    # this year" cannot be said with a lifetime count at all. Counted by the
    # order's Kyiv date over the same lines as everything else here (no
    # returns, no retired sources, the campaign's sales type), so a period
    # covering the whole history counts exactly what `orders` counts. A
    # period with no count means at least one; "exactly N" is both bounds N.
    period_orders_min: Optional[int] = None
    # An upper bound alone has no floor, so `0` is "bought, but not in the
    # period" — a lapsed customer, said directly rather than as a recency
    # floor that cannot name a calendar range.
    period_orders_max: Optional[int] = None
    period_from: Optional[date] = None
    # The last day of the period. With `period_from` it is "from … to …";
    # alone it is "every order up to that date". Never beside `period_days`,
    # which already ends the period today.
    period_to: Optional[date] = None
    period_days: Optional[int] = None

    def __post_init__(self):
        # The API refuses these with a 400 first; this is the same rule held
        # where the SQL is built, so no other caller can render a half-said
        # condition.
        if self.period_from is not None and self.period_days is not None:
            raise ValueError("a period is since a date or within N days, not both")
        if self.period_to is not None and self.period_days is not None:
            raise ValueError("a period ends on a date or today (within N days), not both")
        if self.period_from is not None and self.period_to is not None \
                and self.period_from > self.period_to:
            raise ValueError("period_from must not exceed period_to")
        if self.period_orders_min is not None and not self.has_period:
            raise ValueError("period_orders_min needs period_from, period_to or period_days")
        if self.period_orders_max is not None and not self.has_period:
            raise ValueError("period_orders_max needs period_from, period_to or period_days")
        if self.period_orders_min is not None and self.period_orders_min < 1:
            raise ValueError("period_orders_min must be at least 1")
        if self.period_orders_max is not None and self.period_orders_max < 0:
            raise ValueError("period_orders_max must not be negative")
        if self.period_orders_min is not None and self.period_orders_max is not None \
                and self.period_orders_min > self.period_orders_max:
            raise ValueError("period_orders_min must not exceed period_orders_max")
        if self.period_days is not None and self.period_days < 1:
            raise ValueError("period_days must be at least 1")

    @property
    def has_period(self) -> bool:
        """Is there an orders-in-a-period condition to count for?"""
        return (self.period_from is not None or self.period_to is not None
                or self.period_days is not None)

    def period_count(self, column: str) -> tuple:
        """The aggregate over `allocated` that counts this group's orders.

        Returns ``(expr AS column, params)``. It sits in `cust` beside
        `orders`, over the same rows, which is what keeps its exclusions the
        audience's own. `({today} - order_date) <= N` rather than an interval:
        it is how `recency` is computed, so "within the last 92 days" and
        "last order at most 92 days ago" are one rule and cannot disagree at
        the edge.

        "Since a date" and "within N days" render exactly the text they
        rendered before `period_to` existed — a one-group audience is held to
        the query as it stood then, and a reworded FILTER is a different
        query to hold.
        """
        if self.period_from is not None and self.period_to is not None:
            return (f"COUNT(DISTINCT order_id) FILTER "
                    f"(WHERE order_date >= ? AND order_date <= ?) AS {column}",
                    [self.period_from, self.period_to])
        if self.period_to is not None:
            return (f"COUNT(DISTINCT order_id) FILTER (WHERE order_date <= ?) AS {column}",
                    [self.period_to])
        if self.period_from is not None:
            return (f"COUNT(DISTINCT order_id) FILTER (WHERE order_date >= ?) AS {column}",
                    [self.period_from])
        if self.period_days is not None:
            return (f"COUNT(DISTINCT order_id) FILTER "
                    f"(WHERE ({TODAY_IN_KYIV} - order_date) <= ?) AS {column}",
                    [int(self.period_days)])
        raise ValueError("no period to count")

    def is_empty(self) -> bool:
        """No predicate at all, so no filtering stage to speak of."""
        return not any(
            v not in (None, (), [], "") for v in (
                self.recency_min_days, self.recency_max_days,
                self.orders_min, self.orders_max,
                self.ltv_min, self.ltv_max, self.aov_min, self.aov_max,
                self.first_order_from, self.first_order_to,
                tuple(self.cities), tuple(self.genders), self.gender_min_confidence,
                tuple(self.brands), tuple(self.category_ids),
                tuple(self.source_ids), self.promocode,
                self.period_orders_min, self.period_orders_max,
                self.period_from, self.period_to, self.period_days,
            )
        )

    def as_dict(self) -> Dict[str, Any]:
        """JSON-safe echo, unset fields dropped.

        Frozen with the campaign, so it has to survive a round trip: this is
        what tells a reader six months later which audience was messaged.
        """
        out: Dict[str, Any] = {}
        for key, value in asdict(self).items():
            # Unset is None or empty, never zero: `period_orders_max=0` is
            # "no order in the period", and dropping it would record the
            # audience as "at least one".
            if value in (None, (), [], ""):
                continue
            if isinstance(value, (list, tuple)):
                out[key] = list(value)
            elif isinstance(value, date):
                out[key] = value.isoformat()
            else:
                out[key] = value
        return out

    def predicate(
        self, ltv_column: str, sales_type: str, order_lines: str = "silver_order_lines",
        period_column: Optional[str] = None,
    ) -> tuple:
        """SQL boolean over one row of `scored`, plus its bound parameters.

        Returns ``("TRUE", [])`` when nothing is set, which keeps the funnel
        stage present and equal to the stage before it rather than making the
        whole query shape conditional.

        `order_lines` is the only engine-dependent thing in here — every
        operator used below means the same in both. It comes from the dialect
        rather than being hardcoded, because this fragment is spliced into a
        query that may be running against either store.

        `period_column` names the `cust` column :meth:`period_count` was
        rendered under; it is required exactly when there is a period.
        """
        if self.has_period and not period_column:
            raise ValueError("a period condition needs the column it was counted in")
        parts: List[str] = []
        params: List[Any] = []

        def between(column: str, lo, hi):
            if lo is not None:
                parts.append(f"{column} >= ?")
                params.append(lo)
            if hi is not None:
                parts.append(f"{column} <= ?")
                params.append(hi)

        # Recency runs backwards: "at least 30 days ago" is a *minimum* on the
        # number of days, and reads as the older edge of the window.
        between("recency", self.recency_min_days, self.recency_max_days)
        between("orders", self.orders_min, self.orders_max)
        between(ltv_column, self.ltv_min, self.ltv_max)
        # AOV is derived, not stored; orders is never zero here (a customer
        # exists because they ordered), but NULLIF keeps that honest.
        between(f"({ltv_column} / NULLIF(orders, 0))", self.aov_min, self.aov_max)
        between("first_order_date", self.first_order_from, self.first_order_to)

        if self.cities:
            placeholders = ", ".join("?" * len(self.cities))
            # Cities are free text from KeyCRM: "Київ" and "київ" are the same
            # city and neither spelling is canonical.
            parts.append(f"lower(city) IN ({placeholders})")
            params += [c.strip().lower() for c in self.cities]

        if self.genders:
            placeholders = ", ".join("?" * len(self.genders))
            # `gender IN (...)` and nothing more: NULL never satisfies IN, so
            # the 1.4% the classifier refused drop out of a gendered audience
            # on their own. That is the right answer — a campaign addressing
            # somebody as a woman must not reach a row nobody could decide.
            parts.append(f"gender IN ({placeholders})")
            params += list(self.genders)

        if self.gender_min_confidence:
            from core.gender import at_least

            levels = at_least(self.gender_min_confidence)
            placeholders = ", ".join("?" * len(levels))
            # A floor on the inference, expressed as the set of levels that
            # clear it. Applied whether or not a gender was picked, so
            # "everybody I am sure about" is sayable on its own.
            parts.append(f"gender_confidence IN ({placeholders})")
            params += list(levels)

        if self.has_period:
            # No bound at all is "at least one", as it always was, and renders
            # what it rendered before `period_orders_max` existed. An upper
            # bound alone takes the floor away, so `<= 0` selects customers
            # with no order in the period. Only customers who ordered at all
            # are rows of `cust`, so that is never somebody who never bought.
            if self.period_orders_min is not None or self.period_orders_max is None:
                parts.append(f"{period_column} >= ?")
                params.append(self.period_orders_min or 1)
            if self.period_orders_max is not None:
                parts.append(f"{period_column} <= ?")
                params.append(self.period_orders_max)

        content: List[str] = []
        content_params: List[Any] = []
        if self.brands:
            placeholders = ", ".join("?" * len(self.brands))
            content.append(f"cl.brand IN ({placeholders})")
            content_params += list(self.brands)
        if self.category_ids:
            placeholders = ", ".join("?" * len(self.category_ids))
            # A parent category means the whole branch: picking "Face care"
            # and getting nothing because every product hangs off a child of
            # it is the kind of empty result nobody debugs, they just stop
            # trusting the filter.
            content.append(
                f"(cl.category_id IN ({placeholders}) "
                f"OR cl.parent_category_id IN ({placeholders}))"
            )
            content_params += list(self.category_ids) + list(self.category_ids)
        if self.source_ids:
            placeholders = ", ".join("?" * len(self.source_ids))
            content.append(f"cl.source_id IN ({placeholders})")
            content_params += list(self.source_ids)
        if self.promocode:
            content.append("upper(cl.promocode) = upper(?)")
            content_params.append(self.promocode.strip())

        if content:
            window = ""
            if self.bought_within_days is not None:
                # Interval cannot be parameterised in DuckDB; the value is an
                # int by construction, never user text.
                #
                # `TODAY_IN_KYIV` rather than `CURRENT_DATE`: the two engines
                # are in different timezones on the production host, so the
                # bare keyword would slide this window by a day for three
                # hours every night once `KS_SMS_STORE=postgres`.
                window = (
                    f" AND cl.order_date >= {TODAY_IN_KYIV} "
                    f"- INTERVAL '{int(self.bought_within_days)} days'"
                )
            sales_clause = "" if sales_type == "all" else "AND cl.sales_type = ?"
            exists_params: List[Any] = []
            if sales_type != "all":
                exists_params.append(sales_type)
            parts.append(f"""EXISTS (
                    SELECT 1 FROM {order_lines} cl
                    WHERE cl.buyer_id = scored.buyer_id
                      AND NOT cl.is_return
                      AND cl.is_active_source
                      {sales_clause}
                      AND {' AND '.join(content)}
                      {window}
                )""")
            params += exists_params + content_params

        if not parts:
            return "TRUE", []
        return "(" + " AND ".join(parts) + ")", params


@dataclass(frozen=True)
class SmsAudienceGroup:
    """One group of an audience: its own window and its own filters, ANDed.

    An audience is one or more of these, and a customer is in it if they match
    ANY group. What a group means never depends on the others: its window is
    its own, and everything common to the campaign — sales type, the value
    level, phone validity, opt-outs, one SMS per phone, the control group —
    applies to the union afterwards, not inside a group.

    One group is the audience as it was before groups existed, and selects the
    same people.
    """

    max_recency_days: int = DEFAULT_WINDOW_DAYS
    filters: SmsAudienceFilters = field(default_factory=SmsAudienceFilters)

    def as_dict(self) -> Dict[str, Any]:
        """JSON-safe, in the shape frozen with a campaign."""
        return {"maxRecencyDays": self.max_recency_days,
                "filters": self.filters.as_dict()}


def audience_group_fragments(
    groups: Sequence[SmsAudienceGroup], ltv_column: str, sales_type: str,
    order_lines: str,
) -> Dict[str, Any]:
    """The SQL each group adds to the audience query, and its parameters.

    Returns the widest window (the base window `scored` applies to everyone),
    the period counts for `cust` with their parameters, and one predicate per
    group with its parameters. The two parameter lists bind at different
    places in the query — the counts in `cust`, the predicates in `flagged` —
    so they are kept apart for the caller to splice in textual order.

    A group narrower than the widest window carries its own `recency <= ?`;
    the widest one does not need it, so a single group renders the predicate
    it rendered before groups existed.
    """
    if not groups:
        raise ValueError("an audience needs at least one group")
    if len(groups) > MAX_AUDIENCE_GROUPS:
        raise ValueError(f"an audience holds at most {MAX_AUDIENCE_GROUPS} groups")

    widest = max(g.max_recency_days for g in groups)
    period_columns: List[str] = []
    period_params: List[Any] = []
    predicates: List[str] = []
    predicate_params: List[Any] = []
    for n, group in enumerate(groups, start=1):
        column = None
        if group.filters.has_period:
            column = f"period_orders_{n}"
            expr, params = group.filters.period_count(column)
            period_columns.append(expr)
            period_params += params

        sql, params = group.filters.predicate(
            ltv_column, sales_type, order_lines, period_column=column,
        )
        if group.max_recency_days < widest:
            sql = f"(recency <= ? AND {sql})"
            params = [group.max_recency_days] + params
        predicates.append(sql)
        predicate_params += params

    return {
        "window": widest,
        "period_columns": period_columns,
        "period_params": period_params,
        "group_predicates": predicates,
        "group_params": predicate_params,
    }


# ─── Exclusions ─────────────────────────────────────────────────────────────
#
# "Except whoever bought in the last seven days" (the owner, 2026-11-30). A
# rule is one sentence naming a set of phone numbers, and a number any rule
# names gets no SMS — in neither arm. Rules are not groups: there is no AND
# between them and nothing nests. How they are applied, and why after the
# one-SMS-per-phone dedupe, is `core.sql_dialect` (the exclusions' section).

# How many rules one audience may carry. Each is a set the query builds and a
# count the preview reports; three is what the page offers.
MAX_EXCLUSION_RULES = 3

# `bought` — a purchase, in any sales type, on a source that counts as
# revenue, never a return; `sms` — a message a sent campaign's gateway took.
EXCLUSION_KINDS = ("bought", "sms")

_KYIV = ZoneInfo(DISPLAY_TIMEZONE)


def kyiv_today() -> date:
    """The day an exclusion's relative period is counted back from."""
    return datetime.now(_KYIV).date()


class SmsExclusionRefused(ValueError):
    """An exclusion the store cannot apply as given — a campaign an `sms` rule
    names that does not exist or has not been sent. The sentence names the
    rule (`exclude[N]`, counted from 1), and the route answers it with a 400."""


@dataclass(frozen=True)
class SmsExclusionRule:
    """One exclusion: the phone numbers it names get no SMS.

    ``kind="bought"`` — a purchase under any record of the number: every
    sales type, a source that counts as revenue, never a return or a
    cancellation, which is the follow-up's rule for a purchase. Optionally in
    a period (the last ``period_days`` days, by `today − order_date <= N` as
    every relative time in the wizard reads, so N days is N + 1 calendar
    days; or ``period_from`` / ``period_to``, each inclusive, either end
    open), and optionally of a brand, a category's branch, a promocode, a
    source — all of them one order line's, as a group's content filter is.

    ``kind="sms"`` — a number a sent campaign's message reached: its target
    arm, where the gateway took the message. Sent in the last ``days`` days
    (by the Kyiv date of the send), or in the one ``campaign``.
    """

    kind: str
    period_days: Optional[int] = None
    period_from: Optional[date] = None
    period_to: Optional[date] = None
    brands: Sequence[str] = ()
    category_ids: Sequence[int] = ()
    promocode: Optional[str] = None
    source_ids: Sequence[int] = ()
    days: Optional[int] = None
    campaign: Optional[str] = None

    def __post_init__(self):
        # The API refuses each of these with a 400 that names the rule; this
        # is the same rule held where the SQL is built.
        if self.kind not in EXCLUSION_KINDS:
            raise ValueError(f"an exclusion is one of {', '.join(EXCLUSION_KINDS)}, "
                             f"got {self.kind!r}")
        purchase = (self.period_days, self.period_from, self.period_to,
                    self.promocode, tuple(self.brands), tuple(self.category_ids),
                    tuple(self.source_ids))
        if self.kind == "bought":
            if self.days is not None or self.campaign is not None:
                raise ValueError("a purchase exclusion has no days or campaign")
            if self.period_days is not None and (
                    self.period_from is not None or self.period_to is not None):
                raise ValueError("a period is the last N days or dates, not both")
            if self.period_days is not None and self.period_days < 0:
                raise ValueError("period_days must not be negative")
            if self.period_from is not None and self.period_to is not None \
                    and self.period_from > self.period_to:
                raise ValueError("period_from must not exceed period_to")
            return
        if any(v not in (None, ()) for v in purchase):
            raise ValueError("an SMS exclusion names no purchase")
        if (self.days is None) == (self.campaign is None):
            raise ValueError("an SMS exclusion is the last N days or one campaign, "
                             "exactly one")
        if self.days is not None and self.days < 0:
            raise ValueError("days must not be negative")
        if self.campaign is not None and not self.campaign:
            raise ValueError("campaign must name a campaign")

    def window(self, today: date) -> Tuple[Optional[date], Optional[date]]:
        """A purchase rule's period as dates, each inclusive, None when open.

        The last N days run from `today − N` to today: N + 1 calendar days."""
        if self.period_days is not None:
            return today - timedelta(days=self.period_days), today
        return self.period_from, self.period_to

    def since(self, today: date) -> Optional[date]:
        """The first Kyiv day an `sms` rule of the last N days reaches back to."""
        return None if self.days is None else today - timedelta(days=self.days)

    def predicate(self, today: date) -> Tuple[str, List[Any]]:
        """What narrows this rule's set, and its parameters.

        Over the order line `xl` for a purchase, over the member `m` and its
        campaign `c` for a message (`core.sql_dialect`'s exclusion
        templates). A relative period is bound as the dates it resolves to,
        so the dates frozen with a campaign (`as_dict`) are exactly the ones
        its roster was chosen by. ``"TRUE"`` when nothing narrows it: a
        purchase rule with no period and no content is any purchase, ever.
        """
        parts: List[str] = []
        params: List[Any] = []
        if self.kind == "sms":
            if self.campaign is not None:
                parts.append("c.campaign = ?")
                params.append(self.campaign)
            else:
                parts.append(f"(c.sent_at AT TIME ZONE '{DISPLAY_TIMEZONE}')::date >= ?")
                params.append(self.since(today))
            return " AND ".join(parts), params

        start, end = self.window(today)
        if start is not None:
            parts.append("xl.order_date >= ?")
            params.append(start)
        # The last N days end today, and nothing is ordered after today: only
        # a written end date bounds the period from above.
        if end is not None and self.period_days is None:
            parts.append("xl.order_date <= ?")
            params.append(end)
        if self.brands:
            parts.append(f"xl.brand IN ({', '.join('?' * len(self.brands))})")
            params += list(self.brands)
        if self.category_ids:
            # The branch, as a group's category filter matches it.
            placeholders = ", ".join("?" * len(self.category_ids))
            parts.append(f"(xl.category_id IN ({placeholders}) "
                         f"OR xl.parent_category_id IN ({placeholders}))")
            params += list(self.category_ids) + list(self.category_ids)
        if self.source_ids:
            parts.append(f"xl.source_id IN ({', '.join('?' * len(self.source_ids))})")
            params += list(self.source_ids)
        if self.promocode:
            parts.append("upper(xl.promocode) = upper(?)")
            params.append(self.promocode.strip())
        if not parts:
            return "TRUE", []
        return " AND ".join(parts), params

    def as_dict(self, today: date, sent_at: Any = None) -> Dict[str, Any]:
        """The rule as the API takes it, unset fields dropped, plus `resolved`.

        Frozen with the campaign, so a reader months later sees the dates it
        used rather than "the last 7 days" of a day nobody remembers: a
        purchase rule's ``{"from", "to"}`` (null for an open end), an `sms`
        rule's ``{"since"}`` for the last N days, or ``{"sentAt"}`` — when
        the campaign it names went out — for one campaign.
        """
        out: Dict[str, Any] = {"kind": self.kind}
        for key in ("period_days", "period_from", "period_to", "brands",
                    "category_ids", "promocode", "source_ids", "days", "campaign"):
            value = getattr(self, key)
            if value in (None, (), [], ""):
                continue
            if isinstance(value, (list, tuple)):
                out[key] = list(value)
            elif isinstance(value, date):
                out[key] = value.isoformat()
            else:
                out[key] = value
        if self.kind == "bought":
            start, end = self.window(today)
            out["resolved"] = {"from": start.isoformat() if start else None,
                               "to": end.isoformat() if end else None}
        elif self.days is not None:
            since = self.since(today)
            out["resolved"] = {"since": since.isoformat() if since else None}
        else:
            out["resolved"] = {"sentAt": _iso(sent_at)}
        return out


def exclusion_fragments(
    rules: Sequence[SmsExclusionRule], today: date,
) -> Tuple[List[Tuple[str, str]], List[Any]]:
    """Each rule as `(kind, predicate)` for `sms_segments_select`, and the
    parameters of all of them in the order the rules are given."""
    if len(rules) > MAX_EXCLUSION_RULES:
        raise ValueError(f"an audience holds at most {MAX_EXCLUSION_RULES} exclusions")
    rendered: List[Tuple[str, str]] = []
    params: List[Any] = []
    for rule in rules:
        sql, rule_params = rule.predicate(today)
        rendered.append((rule.kind, sql))
        params += rule_params
    return rendered, params


def _load_json(raw: Any) -> Dict[str, Any]:
    """A stored JSON snapshot, or nothing. Never raises on a bad row."""
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _iso(value: Any) -> Optional[str]:
    """A stored timestamp as JSON can carry it, whichever engine read it."""
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def _local_times(row: Sequence[Any]) -> tuple:
    """asyncpg's UTC timestamps in the offset DuckDB would have used.

    Both engines return the same *instant*; they disagree on how it is
    rendered, because DuckDB hands back values in its session timezone and
    asyncpg always returns UTC. Nothing downstream compares instants — the API
    calls `.isoformat()` — so without this the same campaign would carry
    `2026-08-20T13:00:00+04:00` from one store and `…T09:00:00+00:00` from the
    other, and a frontend that slices the first ten characters off a timestamp
    would show a different date either side of midnight.

    Converting here rather than rendering everything in UTC keeps today's
    responses byte-identical: the engine switch has to be invisible to the
    page, which means matching what the page already receives rather than
    picking the tidier convention.
    """
    return tuple(
        v.astimezone() if isinstance(v, datetime) and v.tzinfo is not None else v
        for v in row
    )


class _SmsTx:
    """Statements inside one transaction, rendered for Postgres.

    The `{table}` holes and `?` markers are the same ones `_sms_run` fills, so
    a statement reads identically whether it runs alone or in a transaction.
    It had a DuckDB twin, `_DuckTx`, until step 14's S14-08: `/sms` has been
    Postgres's alone since 2026-09-06, and a constant since S14-00.
    """

    def __init__(self, dialect):
        self._dialect = dialect

    def _render(self, sql: str) -> str:
        return sql.format(
            campaigns=self._dialect.sms_campaigns,
            members=self._dialect.sms_campaign_members,
            presets=self._dialect.sms_audience_presets,
            optouts=self._dialect.marketing_optouts,
            dlr_events=self._dialect.sms_dlr_events,
            lines=self._dialect.order_lines,
            stocks=self._dialect.offer_stocks,
            buyers=self._dialect.buyers,
        )


class _PgTx(_SmsTx):
    def __init__(self, conn, dialect):
        super().__init__(dialect)
        self._conn = conn

    def _sql(self, sql: str) -> str:
        return numbered(self._render(sql))

    async def all(self, sql, params=None):
        rows = await self._conn.fetch(self._sql(sql), *(params or []))
        return [_local_times(r) for r in rows]

    async def one(self, sql, params=None):
        row = await self._conn.fetchrow(self._sql(sql), *(params or []))
        return _local_times(row) if row is not None else None

    async def none(self, sql, params=None):
        await self._conn.execute(self._sql(sql), *(params or []))

    async def many(self, sql, rows):
        await self._conn.executemany(self._sql(sql), [tuple(r) for r in rows])



# ─── What `/dashboard`'s customer block reads ───────────────────────────────
#
# One body per statement, two engines. Three things these no longer do:
#
#   * the Gold statement asks only for what survives. It selected
#     `unique_customers`, `new_customers` and `returning_customers` too, and
#     every one of them was overwritten a few lines later by a count over
#     Silver — Gold sums *daily* distinct counts, so a buyer who came back on
#     Tuesday was two customers. Reading them was work thrown away.
#   * `{gold_revenue_rollup}` is not optional. Postgres' Gold holds a roll-up
#     row and a row per source; summing both counts every day twice. That is
#     the defect the `/traffic` ROAS query shipped with, and it halved a
#     number nobody could see was halved.
#   * `DATE_DIFF('day', a, b)` is DuckDB's alone. The portable spelling is the
#     one this repository already uses — subtract the dates — and it is the
#     same answer: measured over all 6,822 retail buyers with more than one
#     order, **zero differing, maximum gap zero**.

_INSIGHTS_GOLD_SQL = """
    SELECT SUM(orders_count) AS total_orders,
           SUM(revenue)      AS total_revenue
    FROM {gold_daily_revenue}
    WHERE {where} AND {gold_revenue_rollup}
"""

# THE `GROUP BY date` IS A FIX, NOT A PORT
#
# This had no grouping, and the caller folds the rows into a dict keyed on the
# date — so when more than one row shares a date, the last one silently wins.
# With `sales_type` filtered there is exactly one row per date and it never
# mattered. With `sales_type=all` there are up to three (retail, b2b,
# internal), and the chart showed **one arbitrary sales type's AOV instead of
# the day's**.
#
# Measured on the production backup over a closed 30-day window: 16 days carry
# all three rows, 7 carry two, and **23 of 30 days disagreed with the blended
# figure**. On 2026-08-20 the true AOV is ₴5,171.43 — retail ₴2,382.56 over 46
# orders, b2b ₴19,870.50 over 10, internal ₴495.80 over 4 — and the old chart
# showed one of the last two. Which one was not even stable: nothing orders
# the rows within a date, and two runs of the same query returned b2b and
# internal respectively.
#
# `SUM(revenue) / SUM(orders_count)` is the day's average order value, which
# is what the axis is labelled.
_INSIGHTS_AOV_SQL = """
    SELECT date,
           CASE WHEN SUM(orders_count) > 0
                THEN SUM(revenue) / SUM(orders_count) ELSE 0 END AS aov
    FROM {gold_daily_revenue}
    WHERE {where} AND {gold_revenue_rollup}
    GROUP BY date
    ORDER BY date
"""

# A month's AOV is the month's revenue over its orders, never a mean of its
# days' AOVs — a quiet day would weigh what a sale day weighs. So the monthly
# trend reads the two sums per day and folds them (`core.filters.by_month`).
_INSIGHTS_DAILY_SQL = """
    SELECT date, SUM(revenue) AS revenue, SUM(orders_count) AS orders
    FROM {gold_daily_revenue}
    WHERE {where} AND {gold_revenue_rollup}
    GROUP BY date
    ORDER BY date
"""

_INSIGHTS_CLV_SQL = """
    WITH customer_stats AS (
        SELECT s.buyer_id,
               COUNT(DISTINCT s.id) AS order_count,
               SUM(s.grand_total)   AS total_spent,
               -- Silver's Kyiv dates (L2-10). `CAST(ordered_at AS DATE)` took
               -- the session's zone, UTC in production's Postgres: an order at
               -- 00:30 Kyiv was the day before, and a lifespan a day off.
               MAX(s.order_date) - MIN(s.order_date) AS lifespan_days
        FROM {silver_orders} s
        WHERE s.buyer_id IS NOT NULL
          AND NOT s.is_return
          AND s.is_active_source
          AND {sales_where}
        GROUP BY s.buyer_id
        HAVING COUNT(DISTINCT s.id) > 1
    )
    SELECT COUNT(*), AVG(order_count), AVG(lifespan_days), AVG(total_spent)
    FROM customer_stats
"""

_INSIGHTS_PERIOD_SQL = """
    SELECT COUNT(DISTINCT s.buyer_id),
           COUNT(DISTINCT CASE WHEN s.is_new_customer THEN s.buyer_id END),
           COUNT(DISTINCT CASE WHEN NOT s.is_new_customer THEN s.buyer_id END)
    FROM {silver_orders} s
    WHERE {where}
"""

def insights_period_query(
    start_date: date, end_date: date, *, sales_type: str = "retail",
    promocode: Optional[str] = None,
) -> Tuple[str, List[Any]]:
    """The period's customers over Silver, and its parameters: distinct
    buyers, and of them the new and the returning, on active sources,
    returns left out.

    Two readers ask it — the dashboard's customer block
    (`CustomersMixin.get_customer_insights`) and the assistant's
    `get_customer_insights` tool (`core/chat_tools.py`) — so the two cannot
    count customers two ways. The assistant summed Gold's *daily* distinct
    counts until the review's A22: a buyer who came back on Tuesday was two
    customers, and one buyer read as a 50 % repeat rate. Rendered later by
    the caller's runner (`{silver_orders}` is still a hole).
    """
    where = ["s.order_date BETWEEN ? AND ?", "NOT s.is_return",
             "s.is_active_source", "s.buyer_id IS NOT NULL"]
    params: List[Any] = [start_date, end_date]
    if sales_type != "all":
        where.append("s.sales_type = ?")
        params.append(sales_type)
    if promocode:
        where.append("UPPER(s.promocode) = UPPER(?)")
        params.append(promocode)
    return _INSIGHTS_PERIOD_SQL.replace("{where}", " AND ".join(where)), params


_INSIGHTS_ALLTIME_SQL = """
    WITH customer_orders AS (
        SELECT s.buyer_id, COUNT(DISTINCT s.id) AS order_count
        FROM {silver_orders} s
        WHERE s.buyer_id IS NOT NULL
          AND NOT s.is_return
          AND s.is_active_source
          AND {sales_where}
        GROUP BY s.buyer_id
    )
    SELECT COUNT(*),
           SUM(CASE WHEN order_count >= 2 THEN 1 ELSE 0 END),
           AVG(order_count)
    FROM customer_orders
"""


# ─── The block under a filter of the header ─────────────────────────────────
#
# Until 2026-11-27 the block answered every filter with the unfiltered numbers:
# the route took `source_id`, `brand` and `promocode`, the page sent them and
# the category besides, and the queries read only the promocode, and only for
# the period's buyers. Under one source the cards above described that source
# and this block the whole shop, with nothing on the screen saying so; found
# by reconciling the dashboard against KeyCRM.
#
# Under a filter every figure of the block is the filtered slice's, measured
# the way the cards above measure it (`get_summary_stats`): a source or a
# promocode selects whole orders and keeps their `grand_total`; a brand or a
# category selects lines and counts their `line_amount`, an order once however
# many of its lines match — the brand card's and the marketing report's rule.
# The lifetime figures (the CLV, the purchase frequency, the lifespan, the
# all-time repeat) are the same slice over the whole history: under a brand,
# the brand's repeat buyers and what they spent on it. Without a filter none of
# this runs and the block reads Gold exactly as before.
#
# `{rel}`, `{oid}` and `{amt}` are the slice's relation, order id and amount
# (`insights_filter_scope`); `{where}` its predicates. `{order_lines}` and
# `{silver_orders}` inside `{rel}` are table holes, rendered by the runner.

_FILTERED_TOTALS_SQL = """
    SELECT COUNT(DISTINCT {oid}), COALESCE(SUM({amt}), 0)
    FROM {rel}
    WHERE {where}
"""

_FILTERED_DAILY_SQL = """
    SELECT x.order_date, COALESCE(SUM({amt}), 0), COUNT(DISTINCT {oid})
    FROM {rel}
    WHERE {where}
    GROUP BY x.order_date
    ORDER BY x.order_date
"""

_FILTERED_PEOPLE_SQL = """
    SELECT COUNT(DISTINCT x.buyer_id),
           COUNT(DISTINCT CASE WHEN x.is_new_customer THEN x.buyer_id END),
           COUNT(DISTINCT CASE WHEN NOT x.is_new_customer THEN x.buyer_id END)
    FROM {rel}
    WHERE {where} AND x.buyer_id IS NOT NULL
"""

_FILTERED_CLV_SQL = """
    WITH customer_stats AS (
        SELECT x.buyer_id,
               COUNT(DISTINCT {oid}) AS order_count,
               SUM({amt})            AS total_spent,
               MAX(x.order_date) - MIN(x.order_date) AS lifespan_days
        FROM {rel}
        WHERE {where} AND x.buyer_id IS NOT NULL
        GROUP BY x.buyer_id
        HAVING COUNT(DISTINCT {oid}) > 1
    )
    SELECT COUNT(*), AVG(order_count), AVG(lifespan_days), AVG(total_spent)
    FROM customer_stats
"""

_FILTERED_ALLTIME_SQL = """
    WITH customer_orders AS (
        SELECT x.buyer_id, COUNT(DISTINCT {oid}) AS order_count
        FROM {rel}
        WHERE {where} AND x.buyer_id IS NOT NULL
        GROUP BY x.buyer_id
    )
    SELECT COUNT(*),
           SUM(CASE WHEN order_count >= 2 THEN 1 ELSE 0 END),
           AVG(order_count)
    FROM customer_orders
"""


def insights_filter_scope(
    sales_type: str, *, source_id: Optional[int] = None,
    category_ids: Optional[Sequence[int]] = None, brand: Optional[str] = None,
    promocode: Optional[str] = None,
) -> Tuple[str, str, str, List[str], List[Any]]:
    """`(relation, order id, amount, predicates, params)` of the slice the
    header's filters select, over the alias `x`.

    A brand or a category is a fact about a line, so the slice is the order
    lines and its money the matching lines' value; a source or a promocode
    alone selects whole orders, so the slice is Silver's orders and their
    `grand_total`. The predicates are the earning rows' (`NOT is_return AND
    is_active_source`, Gold's) and the filters', with their parameters in
    textual order. Pure, so a test can render exactly what the block runs.
    """
    line_level = bool(category_ids or brand)
    relation = "{order_lines} x" if line_level else "{silver_orders} x"
    order_id = "x.order_id" if line_level else "x.id"
    amount = "x.line_amount" if line_level else "x.grand_total"
    where = ["NOT x.is_return", "x.is_active_source"]
    params: List[Any] = []
    if sales_type != "all":
        where.append("x.sales_type = ?")
        params.append(sales_type)
    if source_id:
        where.append("x.source_id = ?")
        params.append(source_id)
    if category_ids:
        where.append(f"x.category_id IN ({','.join('?' * len(category_ids))})")
        params.extend(category_ids)
    if brand:
        where.append(brand_where(brand, params, "x"))
    if promocode:
        where.append("UPPER(x.promocode) = UPPER(?)")
        params.append(promocode)
    return relation, order_id, amount, where, params


def _insights_answer(
    *, labels: List[str], aov_data: List[float], monthly: bool,
    total_orders: int, total_revenue: float, people: Sequence[Any],
    clv: Sequence[Any], alltime: Sequence[Any],
) -> Dict[str, Any]:
    """The block's answer from its five readings, with or without a filter.

    `people` is (buyers, new, returning) over the period; `clv` is (repeat
    buyers, their mean orders, mean lifespan in days, mean spend); `alltime`
    is (buyers, buyers with two orders or more, mean orders) — each over the
    same slice as the totals beside them.
    """
    overall_aov = total_revenue / total_orders if total_orders > 0 else 0
    repeat_customer_count = clv[0] or 0
    avg_purchase_frequency = float(clv[1] or 0)
    avg_lifespan_days = float(clv[2] or 0)
    avg_customer_value = float(clv[3] or 0)
    customer_value = avg_customer_value if repeat_customer_count > 0 else 0
    unique_buyers = int(people[0] or 0)
    new_customers = int(people[1] or 0)
    returning_customers = int(people[2] or 0)
    total_customers = unique_buyers
    purchase_frequency = total_orders / unique_buyers if unique_buyers > 0 else 0
    alltime_total_customers = alltime[0] or 0
    alltime_repeat_customers = alltime[1] or 0
    alltime_avg_orders = float(alltime[2] or 0)
    true_repeat_rate = (alltime_repeat_customers / alltime_total_customers * 100) \
        if alltime_total_customers > 0 else 0

    return {
        "newVsReturning": {
            "labels": ["New Customers", "Returning Customers"],
            "data": [new_customers, returning_customers],
            "backgroundColor": ["#2563EB", "#16A34A"]
        },
        "aovTrend": {
            "labels": labels,
            "datasets": [{
                "label": "AOV (UAH)",
                "data": aov_data,
                "borderColor": "#F59E0B",
                "backgroundColor": "rgba(245, 158, 11, 0.1)",
                "fill": True,
                "tension": 0.3
            }],
            # Only for months: a daily answer keeps the body the goldens hold.
            **({"granularity": "monthly"} if monthly else {}),
        },
        "metrics": {
            "totalCustomers": total_customers,
            "newCustomers": new_customers,
            "returningCustomers": returning_customers,
            "totalOrders": total_orders,
            "repeatRate": round((returning_customers / total_customers * 100) if total_customers > 0 else 0, 1),
            "averageOrderValue": round(overall_aov, 2),
            "customerLifetimeValue": round(customer_value, 2),
            "avgPurchaseFrequency": round(avg_purchase_frequency, 2),
            "avgCustomerLifespanDays": round(avg_lifespan_days, 0),
            "purchaseFrequency": round(purchase_frequency, 2),
            "totalCustomersAllTime": alltime_total_customers,
            "repeatCustomersAllTime": alltime_repeat_customers,
            "trueRepeatRate": round(true_repeat_rate, 1),
            "avgOrdersPerCustomer": round(alltime_avg_orders, 2)
        }
    }


def sms_segments_fragments(
    groups: Sequence[SmsAudienceGroup], *, order_lines: str, ltv_basis: str,
    sales_type: str, tiers: Optional[Sequence[str]], grouping: str,
    vip_ltv: float, core_ltv: float, core_min_orders: int,
    reactivation_max_recency: int,
    exclusions: Sequence[SmsExclusionRule] = (),
    today: Optional[date] = None,
) -> tuple:
    """What `get_sms_segments` hands `sms_segments_select`, and its parameters.

    Returns ``(fragments, params, window)``. Pure — no store, no engine but the
    name of its line table — so a test can render exactly what the store
    executes on either engine and run it beside something else, which is how
    one group is held to the query as it stood before groups existed.

    `exclusions` resolve their relative periods against `today` (Kyiv's,
    when not given). Without any, the fragments and parameters are the ones
    before exclusions existed — no `exclusions` key at all.
    """
    # Silver already classifies each order, so filter on the column
    # rather than re-deriving retail/b2b from manager_id here.
    sales_type_filter = "" if sales_type == "all" else "AND l.sales_type = ?"

    # Phones are stored as free text; normalise to digits and keep only
    # full Ukrainian MSISDNs (380 + 9 digits). Everything shorter is a
    # partial record that no SMS gateway will accept.
    # Which lifetime value drives tiering. Both are always computed.
    ltv_column = "revenue_ltv" if ltv_basis == "revenue" else "margin_ltv"

    # The value level is always computed, because it does two separate
    # jobs and only one of them is splitting. As a *filter* — "send to
    # VIP only" — it applies whether or not the campaign is measured in
    # arms; tying it to the split is what made three tier cards read as
    # three audiences.
    tier_case = f"""CASE
                    WHEN c.{ltv_column} >= ? THEN 'VIP'
                    WHEN c.orders >= ? OR c.{ltv_column} >= ? THEN 'CORE'
                    WHEN c.recency <= ? THEN 'REACTIVATION'
                END"""

    # The arm is what the result is measured on. Under "single" there
    # is one, and nobody is dropped for belonging to no level; under
    # "rfm" the arm is the level, and whoever has none falls out.
    if grouping == "single":
        arm_expr = f"'{SINGLE_GROUP_NAME}'"
        ok_tier_expr = "TRUE"
    else:
        arm_expr = "tier_level"
        ok_tier_expr = "tier_level IS NOT NULL"

    audience = audience_group_fragments(
        groups, ltv_column, sales_type, order_lines,
    )
    fragments: Dict[str, Any] = dict(
        ltv_column=ltv_column,
        sales_type_filter=sales_type_filter,
        tier_case=tier_case,
        arm_expr=arm_expr,
        ok_tier_expr=ok_tier_expr,
        group_predicates=audience["group_predicates"],
        period_columns=audience["period_columns"],
        tier_subset=(
            f"WHERE tier_level IN ({', '.join('?' * len(tiers))})"
            if tiers else ""
        ),
    )
    exclusion_params: List[Any] = []
    if exclusions:
        fragments["exclusions"], exclusion_params = exclusion_fragments(
            exclusions, today if today is not None else kyiv_today())

    # Bound in textual order of the `?` placeholders: the line-items
    # filter, the period counts in `cust`, the level CASE, the widest
    # window, each group's predicate in turn, each exclusion's, then the
    # level subset. The holdout split is not among them — it is
    # `core.sms_holdout`, in Python, so that this store and Postgres cannot
    # disagree about who was withheld.
    params: list = []
    if sales_type != "all":
        params.append(sales_type)
    params += audience["period_params"]
    params += [vip_ltv, core_min_orders, core_ltv, reactivation_max_recency]
    params.append(audience["window"])
    params += audience["group_params"]
    params += exclusion_params
    if tiers:
        params += tiers

    return fragments, params, audience["window"]


# The audience query's fixed projection: the customer, the funnel, the group
# mask and the reachable count. One `f_group_N` per group follows, which is
# why the row is sliced rather than unpacked whole.
_SEGMENT_FIXED_COLUMNS = 28


class CustomersMixin:

    async def get_customer_insights(
        self,
        start_date: date,
        end_date: date,
        source_id: Optional[int] = None,
        brand: Optional[str] = None,
        sales_type: str = "retail",
        promocode: Optional[str] = None,
        granularity: str = "daily",
        category_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Customer insights: new vs returning, AOV trend, CLV, repeat rate.

        `granularity="monthly"` gives the AOV trend one point a calendar month,
        labelled `MM.YYYY`, and says so in `granularity` — the trend's rule.

        A source, brand, category or promocode makes every figure the
        filtered slice's (`_filtered_customer_insights`, the note above
        `insights_filter_scope`); without one, the block reads Gold as it
        always has.

        Rides the dashboard's router — this is the dashboard's customer block,
        it reads the same two layers the rest of that tab reads, from
        Postgres, and a failure is refused naming `dashboard` like the cards
        beside it (`KS_READ_DASHBOARD` is not read since step 14's S14-06).

        `_dashboard_run` lives on `RevenueMixin` and is reached through `self`
        from here, which is one mixin boundary crossed on purpose. The
        alternative is a second router with the same refusal, and two places
        that have to stay in step about what happens when Postgres is down. `render_tables` was extracted from a
        mixin for this reason when it gained a *third* consumer; this is the
        second, and the note is here so the next one moves it.
        """
        if source_id or brand or category_id or promocode:
            return await self._filtered_customer_insights(
                start_date, end_date, source_id=source_id, brand=brand,
                category_id=category_id, sales_type=sales_type,
                promocode=promocode, granularity=granularity)

        gold_where = ["date BETWEEN ? AND ?"]
        gold_params: List[Any] = [start_date, end_date]
        if sales_type != "all":
            gold_where.append("sales_type = ?")
            gold_params.append(sales_type)
        gold_where_sql = " AND ".join(gold_where)

        rows = await self._dashboard_run(
            _INSIGHTS_GOLD_SQL.replace("{where}", gold_where_sql), gold_params)
        gold_result = rows[0] if rows else (0, 0)
        total_orders = int(gold_result[0] or 0)
        total_revenue = float(gold_result[1] or 0)

        monthly = granularity == "monthly"
        aov_sql = _INSIGHTS_DAILY_SQL if monthly else _INSIGHTS_AOV_SQL
        aov_results = await self._dashboard_run(
            aov_sql.replace("{where}", gold_where_sql), gold_params)

        labels = []
        aov_data = []
        if monthly:
            daily = {row[0]: (float(row[1] or 0), int(row[2] or 0)) for row in aov_results}
            for label, revenue, orders in by_month(start_date, end_date, daily):
                labels.append(label)
                aov_data.append(round(revenue / orders, 2) if orders > 0 else 0)
        else:
            aov_by_day = {row[0]: float(row[1]) for row in aov_results}
            current = start_date
            while current <= end_date:
                labels.append(current.strftime("%d.%m"))
                aov_data.append(round(aov_by_day.get(current, 0), 2))
                current += timedelta(days=1)

        # ── CLV, over every order a buyer ever placed ──
        sales_where = "s.sales_type = ?" if sales_type != "all" else "1=1"
        clv_params: List[Any] = [sales_type] if sales_type != "all" else []

        rows = await self._dashboard_run(
            _INSIGHTS_CLV_SQL.replace("{sales_where}", sales_where), clv_params)
        clv_result = rows[0] if rows else (0, 0, 0, 0)

        # ── The period's customers, counted over Silver ──
        # Gold sums *daily* distinct counts, so a buyer who came back on
        # Tuesday is two customers there. These are the numbers that reach the
        # screen; Gold's are not read at all.
        rows = await self._dashboard_run(*insights_period_query(
            start_date, end_date, sales_type=sales_type, promocode=promocode))
        pf_result = rows[0] if rows else (0, 0, 0)

        rows = await self._dashboard_run(
            _INSIGHTS_ALLTIME_SQL.replace("{sales_where}", sales_where), clv_params)
        alltime_result = rows[0] if rows else (0, 0, 0)

        return _insights_answer(
            labels=labels, aov_data=aov_data, monthly=monthly,
            total_orders=total_orders, total_revenue=total_revenue,
            people=pf_result, clv=clv_result, alltime=alltime_result)

    async def _filtered_customer_insights(
        self,
        start_date: date,
        end_date: date,
        *,
        source_id: Optional[int],
        brand: Optional[str],
        category_id: Optional[int],
        sales_type: str,
        promocode: Optional[str],
        granularity: str,
    ) -> Dict[str, Any]:
        """The block over the slice the header's filters select.

        Every figure from one scope (`insights_filter_scope`): the period's
        orders, money, AOV by day and people, then the same slice over the
        whole history for the lifetime figures. The note above the scope says
        how each one is measured; the answer's shape is the unfiltered one's.
        """
        store = cast("RevenueMixin", self)
        cat_ids = await store._category_ids(category_id) if category_id else None
        rel, oid, amt, where, params = insights_filter_scope(
            sales_type, source_id=source_id, category_ids=cat_ids, brand=brand,
            promocode=promocode)

        def query(sql: str, *, period: bool) -> Tuple[str, List[Any]]:
            clauses = (["x.order_date BETWEEN ? AND ?"] if period else []) + where
            text = (sql.replace("{rel}", rel).replace("{oid}", oid)
                    .replace("{amt}", amt).replace("{where}", " AND ".join(clauses)))
            return text, ([start_date, end_date] if period else []) + list(params)

        totals = await store._dashboard_run(*query(_FILTERED_TOTALS_SQL, period=True))
        daily_rows = await store._dashboard_run(*query(_FILTERED_DAILY_SQL, period=True))
        people = await store._dashboard_run(*query(_FILTERED_PEOPLE_SQL, period=True))
        clv = await store._dashboard_run(*query(_FILTERED_CLV_SQL, period=False))
        alltime = await store._dashboard_run(*query(_FILTERED_ALLTIME_SQL, period=False))

        monthly = granularity == "monthly"
        daily = {row[0]: (float(row[1] or 0), int(row[2] or 0)) for row in daily_rows}
        labels: List[str] = []
        aov_data: List[float] = []
        if monthly:
            for label, revenue, orders in by_month(start_date, end_date, daily):
                labels.append(label)
                aov_data.append(round(revenue / orders, 2) if orders > 0 else 0)
        else:
            current = start_date
            while current <= end_date:
                revenue, orders = daily.get(current, (0.0, 0))
                labels.append(current.strftime("%d.%m"))
                aov_data.append(round(revenue / orders, 2) if orders > 0 else 0)
                current += timedelta(days=1)

        total = totals[0] if totals else (0, 0)
        return _insights_answer(
            labels=labels, aov_data=aov_data, monthly=monthly,
            total_orders=int(total[0] or 0), total_revenue=float(total[1] or 0),
            people=people[0] if people else (0, 0, 0),
            clv=clv[0] if clv else (0, 0, 0, 0),
            alltime=alltime[0] if alltime else (0, 0, 0))

    async def get_cohort_retention(
        self,
        months_back: int = 12,
        retention_months: int = 6,
        sales_type: str = "retail"
    ) -> Dict[str, Any]:
        """
        Get cohort retention analysis.

        Shows what percentage of customers from each cohort (first purchase month)
        returned to make purchases in subsequent months.

        Args:
            months_back: How many months of cohorts to analyze
            retention_months: How many months of retention to track (M0 to Mn)
            sales_type: Filter by sales type (retail/b2b/all)

        Returns:
            Dict with cohorts, retention matrix, and summary metrics
        """
        # Build sales type filter
        # Silver already carries `sales_type`, materialised per order by the
        # one CASE in `refresh_warehouse_layers`. These five methods used to
        # re-derive it from `manager_id` against RETAIL_MANAGER_IDS, which
        # was a second home for the rule and had gone stale in two ways:
        # it required `source_id = 4` for a manager-less order where Silver
        # requires nothing, and it read the *constant* list rather than
        # `managers.is_retail`, which is what a human edits. Measured on
        # production: 1,781 non-return orders are retail to every other tab
        # and were invisible here, and 175 were the other way round.
        #
        # It is also the only spelling that can be asked of a third engine:
        # a column, not a manager list rendered into SQL.
        sales_type_filter = (
            "" if sales_type == "all"
            else f"AND o.sales_type = '{sales_type}'"
        )

        rows = await self._analytics_rows(
            lambda d: cohort_retention_select(
                d, sales_type_filter=sales_type_filter,
                months_back=months_back,
            ),
            [retention_months],
            COHORT_RETENTION_TYPES,
        )

        # Build cohort data structure
        cohorts = {}
        for cohort, size, month_num, retained, pct in rows:
            if cohort not in cohorts:
                cohorts[cohort] = {
                    "size": size,
                    "retention": {}
                }
            cohorts[cohort]["retention"][month_num] = {
                "count": retained,
                "percent": pct
            }

        # Calculate summary metrics
        total_cohort_size = sum(c["size"] for c in cohorts.values())

        # Weighted average retention by month (weight = cohort size)
        avg_retention = {}
        for m in range(retention_months + 1):
            weighted_sum = 0
            total_weight = 0
            for c in cohorts.values():
                entry = c["retention"].get(m)
                if entry is not None:
                    pct = entry.get("percent", 0)
                    weighted_sum += pct * c["size"]
                    total_weight += c["size"]
            if total_weight > 0:
                avg_retention[m] = round(weighted_sum / total_weight, 1)

        return {
            "cohorts": [
                {
                    "month": cohort,
                    "size": data["size"],
                    "retention": [
                        data["retention"].get(m, {}).get("percent", None)
                        for m in range(retention_months + 1)
                    ]
                }
                for cohort, data in sorted(cohorts.items(), reverse=True)
            ],
            "retentionMonths": retention_months,
            "summary": {
                "totalCohorts": len(cohorts),
                "totalCustomers": total_cohort_size,
                "avgRetention": avg_retention
            }
        }

    async def get_enhanced_cohort_retention(
        self,
        months_back: int = 12,
        retention_months: int = 6,
        sales_type: str = "retail",
        include_revenue: bool = True
    ) -> Dict[str, Any]:
        """
        Get enhanced cohort retention analysis with revenue tracking.

        Shows customer retention percentages AND revenue retention for each cohort.

        Args:
            months_back: How many months of cohorts to analyze
            retention_months: How many months of retention to track (M0 to Mn)
            sales_type: Filter by sales type (retail/b2b/all)
            include_revenue: Include revenue retention metrics

        Returns:
            Dict with cohorts, customer retention, revenue retention, and summary
        """
        # Build sales type filter
        # Silver already carries `sales_type`, materialised per order by the
        # one CASE in `refresh_warehouse_layers`. These five methods used to
        # re-derive it from `manager_id` against RETAIL_MANAGER_IDS, which
        # was a second home for the rule and had gone stale in two ways:
        # it required `source_id = 4` for a manager-less order where Silver
        # requires nothing, and it read the *constant* list rather than
        # `managers.is_retail`, which is what a human edits. Measured on
        # production: 1,781 non-return orders are retail to every other tab
        # and were invisible here, and 175 were the other way round.
        #
        # It is also the only spelling that can be asked of a third engine:
        # a column, not a manager list rendered into SQL.
        sales_type_filter = (
            "" if sales_type == "all"
            else f"AND o.sales_type = '{sales_type}'"
        )

        rows = await self._analytics_rows(
            lambda d: enhanced_cohort_retention_select(
                d, sales_type_filter=sales_type_filter,
                months_back=months_back,
            ),
            [retention_months],
            ENHANCED_RETENTION_TYPES,
        )

        # Build cohort data structure
        cohorts = {}
        for cohort, size, m0_rev, month_num, retained, pct, rev, rev_pct in rows:
            if cohort not in cohorts:
                cohorts[cohort] = {
                    "size": size,
                    "m0_revenue": float(m0_rev or 0),
                    "retention": {},
                    "revenue_retention": {},
                    "revenue": {}
                }
            cohorts[cohort]["retention"][month_num] = float(pct) if pct is not None else None
            cohorts[cohort]["revenue_retention"][month_num] = float(rev_pct) if rev_pct is not None else None
            cohorts[cohort]["revenue"][month_num] = float(rev or 0)

        # Calculate summary metrics
        total_cohort_size = sum(c["size"] for c in cohorts.values())
        total_revenue = sum(c["m0_revenue"] for c in cohorts.values())

        # Weighted average retention by month (weight = cohort size)
        avg_customer_retention = {}
        avg_revenue_retention = {}
        for m in range(retention_months + 1):
            cust_weighted_sum = 0
            cust_total_weight = 0
            rev_weighted_sum = 0
            rev_total_weight = 0
            for c in cohorts.values():
                cust_pct = c["retention"].get(m)
                if cust_pct is not None:
                    cust_weighted_sum += cust_pct * c["size"]
                    cust_total_weight += c["size"]
                rev_pct = c["revenue_retention"].get(m)
                if rev_pct is not None:
                    rev_weighted_sum += rev_pct * c["size"]
                    rev_total_weight += c["size"]
            if cust_total_weight > 0:
                avg_customer_retention[m] = round(cust_weighted_sum / cust_total_weight, 1)
            if rev_total_weight > 0:
                avg_revenue_retention[m] = round(rev_weighted_sum / rev_total_weight, 1)

        # ── Compute insights ──────────────────────────────────────
        sorted_cohort_list = [
            {"month": k, **v}
            for k, v in sorted(cohorts.items())
        ]

        insights = self._compute_cohort_insights(
            sorted_cohort_list, avg_customer_retention, retention_months
        )

        return {
            "cohorts": [
                {
                    "month": cohort,
                    "size": data["size"],
                    "retention": [
                        data["retention"].get(m)
                        for m in range(retention_months + 1)
                    ],
                    "revenueRetention": [
                        data["revenue_retention"].get(m)
                        for m in range(retention_months + 1)
                    ] if include_revenue else None,
                    "revenue": [
                        round(data["revenue"].get(m, 0), 2)
                        for m in range(retention_months + 1)
                    ] if include_revenue else None
                }
                for cohort, data in sorted(cohorts.items(), reverse=True)
            ],
            "retentionMonths": retention_months,
            "summary": {
                "totalCohorts": len(cohorts),
                "totalCustomers": total_cohort_size,
                "avgCustomerRetention": avg_customer_retention,
                "avgRevenueRetention": avg_revenue_retention if include_revenue else None,
                "totalRevenue": round(total_revenue, 2) if include_revenue else None
            },
            "insights": insights
        }

    @staticmethod
    def _compute_cohort_insights(
        sorted_cohorts: list,
        avg_customer_retention: dict,
        retention_months: int
    ) -> dict:
        """Compute derived insights from cohort retention data."""
        if not sorted_cohorts:
            return {
                "retentionTrend": None,
                "cohortQualityTrend": None,
                "revenueImpact": None,
                "decayAnalysis": None,
            }

        # Helper: weighted average M1 for a subset of cohorts
        def weighted_m1(cohort_list):
            total_w, total_s = 0.0, 0
            for c in cohort_list:
                m1 = c["retention"].get(1)
                if m1 is not None and c["size"] > 0:
                    total_w += float(m1) * c["size"]
                    total_s += c["size"]
            return round(total_w / total_s, 1) if total_s > 0 else None

        # ── 5A.2 Retention trend ──
        cohorts_with_m1 = [c for c in sorted_cohorts if c["retention"].get(1) is not None]
        retention_trend = None
        if len(cohorts_with_m1) >= 4:
            recent = cohorts_with_m1[-3:]
            older = cohorts_with_m1[:3]
            recent_avg = weighted_m1(recent)
            older_avg = weighted_m1(older)
            if recent_avg is not None and older_avg is not None:
                delta = round(recent_avg - older_avg, 1)
                if abs(delta) < 1:
                    direction = "stable"
                elif delta > 0:
                    direction = "improving"
                else:
                    direction = "declining"
                retention_trend = {
                    "recentM1": recent_avg,
                    "olderM1": older_avg,
                    "delta": delta,
                    "direction": direction,
                }

        # ── 5A.3 Cohort quality trend ──
        quality_scores = []
        for c in sorted_cohorts:
            m1 = c["retention"].get(1)
            if m1 is None:
                continue
            m1 = float(m1)
            m3 = c["retention"].get(3)
            score = round(0.6 * m1 + 0.4 * float(m3), 1) if m3 is not None else round(m1, 1)
            quality_scores.append({"month": c["month"], "score": score})

        cohort_quality = None
        if quality_scores:
            best = max(quality_scores, key=lambda x: x["score"])
            worst = min(quality_scores, key=lambda x: x["score"])
            latest = quality_scores[-1]
            avg_score = round(sum(q["score"] for q in quality_scores) / len(quality_scores), 1)
            cohort_quality = {
                "bestCohort": {"month": best["month"], "score": best["score"]},
                "worstCohort": {"month": worst["month"], "score": worst["score"]},
                "latestScore": latest["score"],
                "avgScore": avg_score,
            }

        # ── 5A.4 Revenue impact ──
        revenue_impact = None
        cohorts_with_data = [
            c for c in sorted_cohorts
            if c["retention"].get(1) is not None and c["size"] > 0
        ]
        if cohorts_with_data:
            best_m1 = max(float(c["retention"].get(1, 0)) for c in cohorts_with_data)
            total_extra_customers = 0.0
            total_m1_revenue = 0.0
            total_m1_customers = 0
            for c in cohorts_with_data:
                current_m1 = float(c["retention"].get(1, 0) or 0)
                m1_rev = float(c.get("revenue", {}).get(1, 0) or 0)
                m1_cust_count = round(c["size"] * current_m1 / 100) if current_m1 > 0 else 0
                total_m1_revenue += m1_rev
                total_m1_customers += m1_cust_count
                if current_m1 < best_m1:
                    extra = c["size"] * (best_m1 - current_m1) / 100
                    total_extra_customers += extra

            avg_rev_per_cust = (
                total_m1_revenue / total_m1_customers
                if total_m1_customers > 0 else 0
            )
            potential = round(total_extra_customers * avg_rev_per_cust, 2)
            num_cohorts = len(cohorts_with_data)
            monthly_potential = round(potential / num_cohorts, 2) if num_cohorts > 0 else 0

            revenue_impact = {
                "bestM1": best_m1,
                "potentialExtraCustomers": round(total_extra_customers),
                "potentialExtraRevenue": potential,
                "monthlyPotential": monthly_potential,
            }

        # ── 5A.5 Decay analysis ──
        m1_avg = float(avg_customer_retention.get(1, 0) or 0)
        half_life = None
        if m1_avg > 0:
            for m in range(2, retention_months + 1):
                val = float(avg_customer_retention.get(m, 0) or 0)
                if val <= m1_avg / 2:
                    half_life = m
                    break

        stabilization_month = None
        for m in range(2, retention_months + 1):
            prev = float(avg_customer_retention.get(m - 1, 0) or 0)
            curr = float(avg_customer_retention.get(m, 0) or 0)
            if prev > 0 and abs(prev - curr) < 2:
                stabilization_month = m
                break

        terminal_raw = avg_customer_retention.get(retention_months)
        terminal = float(terminal_raw) if terminal_raw is not None else None
        m3_val = float(avg_customer_retention.get(3, 0) or 0)
        m1_to_m3_drop = round(m1_avg - m3_val, 1) if m1_avg > 0 and m3_val else 0

        decay_analysis = {
            "halfLifeMonth": half_life,
            "stabilizationMonth": stabilization_month,
            "terminalRetention": terminal,
            "m1ToM3Drop": m1_to_m3_drop,
        }

        return {
            "retentionTrend": retention_trend,
            "cohortQualityTrend": cohort_quality,
            "revenueImpact": revenue_impact,
            "decayAnalysis": decay_analysis,
        }

    async def get_days_to_second_purchase(
        self,
        months_back: int = 12,
        sales_type: str = "retail"
    ) -> Dict[str, Any]:
        """
        Analyze time between first and second purchase.

        Groups customers into buckets based on how many days it took them
        to make their second purchase. Useful for understanding repurchase cycles.

        Args:
            months_back: How many months of first-time customers to analyze
            sales_type: Filter by sales type (retail/b2b/all)

        Returns:
            Dict with buckets, customer counts, and summary statistics
        """
        # Build sales type filter
        # Silver already carries `sales_type`, materialised per order by the
        # one CASE in `refresh_warehouse_layers`. These five methods used to
        # re-derive it from `manager_id` against RETAIL_MANAGER_IDS, which
        # was a second home for the rule and had gone stale in two ways:
        # it required `source_id = 4` for a manager-less order where Silver
        # requires nothing, and it read the *constant* list rather than
        # `managers.is_retail`, which is what a human edits. Measured on
        # production: 1,781 non-return orders are retail to every other tab
        # and were invisible here, and 175 were the other way round.
        #
        # It is also the only spelling that can be asked of a third engine:
        # a column, not a manager list rendered into SQL.
        sales_type_filter = (
            "" if sales_type == "all"
            else f"AND o.sales_type = '{sales_type}'"
        )

        rows = await self._analytics_rows(
            lambda d: days_to_second_purchase_select(
                d, sales_type_filter=sales_type_filter,
                months_back=months_back,
            ),
            [],
            DAYS_TO_SECOND_TYPES,
        )

        # Extract global stats from first row
        median_days = rows[0][3] if rows else None
        avg_days_overall = rows[0][4] if rows else None

        # Calculate totals and percentages
        total_repeat = sum(row[1] for row in rows)
        buckets = []
        for row in rows:
            bucket, customers, avg_days = row[0], row[1], row[2]
            buckets.append({
                "bucket": bucket,
                "customers": customers,
                "avgDays": avg_days,
                "percentage": round(100.0 * customers / total_repeat, 1) if total_repeat > 0 else 0
            })

        return {
            "buckets": buckets,
            "summary": {
                "totalRepeatCustomers": total_repeat,
                "medianDays": round(median_days, 1) if median_days else None,
                "avgDays": round(avg_days_overall, 1) if avg_days_overall else None
            }
        }

    async def get_cohort_ltv(
        self,
        months_back: int = 12,
        retention_months: int = 12,
        sales_type: str = "retail"
    ) -> Dict[str, Any]:
        """
        Get cumulative lifetime value by cohort.

        Shows how much revenue each cohort has generated over time,
        with cumulative totals per month since first purchase.

        Args:
            months_back: How many months of cohorts to analyze
            sales_type: Filter by sales type (retail/b2b/all)

        Returns:
            Dict with cohort LTV data and summary statistics
        """
        # Build sales type filter
        # Silver already carries `sales_type`, materialised per order by the
        # one CASE in `refresh_warehouse_layers`. These five methods used to
        # re-derive it from `manager_id` against RETAIL_MANAGER_IDS, which
        # was a second home for the rule and had gone stale in two ways:
        # it required `source_id = 4` for a manager-less order where Silver
        # requires nothing, and it read the *constant* list rather than
        # `managers.is_retail`, which is what a human edits. Measured on
        # production: 1,781 non-return orders are retail to every other tab
        # and were invisible here, and 175 were the other way round.
        #
        # It is also the only spelling that can be asked of a third engine:
        # a column, not a manager list rendered into SQL.
        sales_type_filter = (
            "" if sales_type == "all"
            else f"AND o.sales_type = '{sales_type}'"
        )

        rows = await self._analytics_rows(
            lambda d: cohort_ltv_select(
                d, sales_type_filter=sales_type_filter,
                months_back=months_back,
            ),
            [retention_months],
            COHORT_LTV_TYPES,
        )

        # Build cohort LTV structure with cumulative revenue
        cohorts = {}
        for cohort, size, months_since, revenue, active in rows:
            if cohort not in cohorts:
                cohorts[cohort] = {
                    "size": size,
                    "monthly_revenue": {},
                    "cumulative": []
                }
            cohorts[cohort]["monthly_revenue"][months_since] = revenue or 0

        # Calculate cumulative revenue for each cohort
        for cohort_data in cohorts.values():
            cumulative = 0
            cumulative_list = []
            for m in range(retention_months + 1):  # M0 to Mn
                cumulative += cohort_data["monthly_revenue"].get(m, 0)
                cumulative_list.append(round(cumulative, 2))
            cohort_data["cumulative"] = cumulative_list

        # Calculate weighted average LTV (weight = cohort size)
        total_rev = sum(c["cumulative"][-1] for c in cohorts.values())
        total_size = sum(c["size"] for c in cohorts.values())
        avg_ltv = round(total_rev / total_size, 2) if total_size > 0 else 0

        # Find best cohort
        best_cohort = max(
            cohorts.items(),
            key=lambda x: x[1]["cumulative"][-1] / x[1]["size"] if x[1]["size"] > 0 else 0,
            default=(None, {"cumulative": [0], "size": 1})
        )

        return {
            "cohorts": [
                {
                    "month": cohort,
                    "customerCount": data["size"],
                    "cumulativeRevenue": data["cumulative"],
                    "avgLTV": round(data["cumulative"][-1] / data["size"], 2) if data["size"] > 0 else 0
                }
                for cohort, data in sorted(cohorts.items(), reverse=True)
            ],
            "summary": {
                "avgLTV": avg_ltv,
                "bestCohort": best_cohort[0],
                "bestCohortLTV": round(best_cohort[1]["cumulative"][-1] / best_cohort[1]["size"], 2) if best_cohort[1]["size"] > 0 else 0
            }
        }

    async def get_at_risk_customers(
        self,
        days_threshold: int = 90,
        months_back: int = 12,
        sales_type: str = "retail"
    ) -> Dict[str, Any]:
        """
        Identify at-risk customers who haven't purchased recently.

        Segments customers by their cohort and identifies those who haven't
        made a purchase in the specified number of days.

        Args:
            days_threshold: Days since last purchase to consider "at risk"
            sales_type: Filter by sales type (retail/b2b/all)

        Returns:
            Dict with at-risk counts by cohort and summary statistics
        """
        # Build sales type filter
        # Silver already carries `sales_type`, materialised per order by the
        # one CASE in `refresh_warehouse_layers`. These five methods used to
        # re-derive it from `manager_id` against RETAIL_MANAGER_IDS, which
        # was a second home for the rule and had gone stale in two ways:
        # it required `source_id = 4` for a manager-less order where Silver
        # requires nothing, and it read the *constant* list rather than
        # `managers.is_retail`, which is what a human edits. Measured on
        # production: 1,781 non-return orders are retail to every other tab
        # and were invisible here, and 175 were the other way round.
        #
        # It is also the only spelling that can be asked of a third engine:
        # a column, not a manager list rendered into SQL.
        sales_type_filter = (
            "" if sales_type == "all"
            else f"AND o.sales_type = '{sales_type}'"
        )

        churn_threshold = days_threshold * 2

        rows = await self._analytics_rows(
            lambda d: at_risk_customers_select(
                d, sales_type_filter=sales_type_filter,
                months_back=months_back,
            ),
            [
            days_threshold, churn_threshold,  # at_risk_count (between threshold and 2x)
            days_threshold,  # at_risk_pct (> threshold)
            days_threshold,  # at_risk_revenue
            days_threshold,  # avg_orders_at_risk
            churn_threshold,  # churned_count (> 2x threshold)
        ],
            AT_RISK_TYPES,
        )

        cohorts = []
        total_at_risk = 0
        total_churned = 0
        total_customers = 0
        for cohort, total, at_risk, pct, revenue, avg_orders, churned in rows:
            cohorts.append({
                "cohort": cohort,
                "totalCustomers": total,
                "atRiskCount": at_risk,
                "atRiskPct": pct,
                "atRiskRevenue": round(revenue, 2) if revenue else 0,
                "avgOrdersAtRisk": round(avg_orders, 1) if avg_orders else 0,
                "churnedCount": churned
            })
            total_at_risk += at_risk
            total_churned += churned
            total_customers += total

        return {
            "cohorts": cohorts,
            "daysThreshold": days_threshold,
            "summary": {
                "totalAtRisk": total_at_risk,
                "totalCustomers": total_customers,
                "overallAtRiskPct": round(100.0 * total_at_risk / total_customers, 1) if total_customers > 0 else 0,
                "totalChurned": total_churned,
                "churnPct": round(100.0 * total_churned / total_customers, 1) if total_customers > 0 else 0
            }
        }

    # ─── Saved audiences ─────────────────────────────────────────────────

    # ── one statement, on the store that owns /sms ──────────────────────────
    #
    # The audience query has a shared body because it carries rules. These
    # statements carry almost none, so what they need is not a second dialect
    # but one place that knows how Postgres spells a placeholder and a table
    # name. The SQL below is written once, with `{table}` holes and `?`
    # markers, exactly as the audience body is.
    #
    # Postgres alone since step 14's S14-08: `KS_SMS_STORE=postgres` has been
    # production since 2026-09-06 with no way back, a constant since S14-00,
    # and the DuckDB branches of `_sms_tx`, `_sms_run` and the audience are
    # gone. Nothing here takes the store's own connection — §34's invariant,
    # which now holds by construction.

    async def _analytics_rows(self, render, params, types):
        """Rows for one customer-analytics query, from ClickHouse.

        One path since step 14's S14-07: the ClickHouse read, and on any
        failure a refusal — `read_fallback.refuse`, a 503 naming `cohorts`,
        which is what `fall_back` and `no_engine` gave under
        `KS_READ_FALLBACK=off`, production's mode since 2026-10-09. These
        queries have no Postgres body, so ClickHouse is their one engine.
        `KS_READ_COHORTS` is not read, and nothing here reaches for DuckDB;
        without `KS_CH_URL` `ch_cohorts.fetch` raises and that is the refusal.

        `render` takes an `AnalyticsDialect` and returns the SQL — one
        function per body, so the engine never gets a body of its own.
        """
        from core import ch_cohorts

        try:
            return await ch_cohorts.fetch(render(CLICKHOUSE_ANALYTICS), params, types)
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("cohorts", exc)

    @asynccontextmanager
    async def _sms_tx(self):
        """Several SMS statements, one Postgres transaction.

        The freeze writes a campaign and its roster, and a failure between the
        two would leave a campaign whose control group does not exist — which
        looks like a campaign and cannot be measured.
        """
        from core.pg import get_pool, require_revision

        pool = await get_pool()
        await require_revision()
        async with pool.acquire() as conn:
            async with conn.transaction():
                yield _PgTx(conn, POSTGRES)

    async def _sms_run(self, sql: str, params: Optional[List[Any]] = None,
                       *, mode: str = "all"):
        """Run one SMS statement against Postgres, the store that owns the tab."""
        from core import pg_sms_read

        params = list(params or [])
        rendered = numbered(sql.format(
            campaigns=POSTGRES.sms_campaigns,
            members=POSTGRES.sms_campaign_members,
            presets=POSTGRES.sms_audience_presets,
            optouts=POSTGRES.marketing_optouts,
            dlr_events=POSTGRES.sms_dlr_events,
            lines=POSTGRES.order_lines,
            stocks=POSTGRES.offer_stocks,
            buyers=POSTGRES.buyers,
        ))
        if mode == "all":
            rows = await pg_sms_read.fetch(rendered, params)
            return [_local_times(r) for r in rows]
        if mode == "one":
            row = await pg_sms_read.fetch_one(rendered, params)
            return _local_times(row) if row is not None else None
        await pg_sms_read.execute(rendered, params)
        return None

    async def list_sms_audience_presets(self) -> List[Dict[str, Any]]:
        """Saved audiences, built-in ones first.

        The built-ins live in code rather than in the table so they cannot be
        deleted or edited into something that no longer matches what the page
        describes — the classic RFM cohort is the reference every past campaign
        was built from, and it has to keep meaning the same thing.
        """
        rows = await self._sms_run("""
            SELECT name, criteria, created_by, created_at, updated_at
            FROM {presets}
            ORDER BY name
        """)

        saved = [
            {
                "name": name,
                "criteria": json.loads(criteria) if criteria else {},
                "createdBy": created_by,
                "createdAt": created_at.isoformat() if created_at else None,
                "updatedAt": updated_at.isoformat() if updated_at else None,
                "builtin": False,
            }
            for name, criteria, created_by, created_at, updated_at in rows
        ]
        builtin = [
            {
                "name": name,
                "criteria": dict(criteria),
                "createdBy": None,
                "createdAt": None,
                "updatedAt": None,
                "builtin": True,
            }
            for name, criteria in BUILTIN_AUDIENCE_PRESETS.items()
        ]
        return builtin + saved

    async def save_sms_audience_preset(
        self, name: str, criteria: Dict[str, Any], created_by: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Store or replace a saved audience.

        Raises ValueError on a built-in name: shadowing "RFM tiers" with
        something else would make every conversation about it ambiguous.
        """
        if name in BUILTIN_AUDIENCE_PRESETS:
            raise ValueError(f"{name!r} is a built-in audience and cannot be replaced")

        payload = json.dumps(criteria, ensure_ascii=False, default=str)
        await self._sms_run("""
            -- now(), not CURRENT_TIMESTAMP: inside an upsert DuckDB reads the
            -- bare keyword as a column reference and fails to bind it. Both
            -- engines take now().
            INSERT INTO {presets} (name, criteria, created_by, updated_at)
            VALUES (?, ?, ?, now())
            ON CONFLICT (name) DO UPDATE SET
                criteria = excluded.criteria,
                updated_at = now()
        """, [name, payload, created_by], mode="none")
        return {"name": name, "criteria": criteria, "builtin": False}

    async def delete_sms_audience_preset(self, name: str) -> bool:
        """Remove a saved audience. Returns False if there was none."""
        if name in BUILTIN_AUDIENCE_PRESETS:
            raise ValueError(f"{name!r} is a built-in audience and cannot be deleted")

        row = await self._sms_run(
            "DELETE FROM {presets} WHERE name = ? RETURNING name", [name], mode="one",
        )
        return row is not None

    async def freeze_sms_campaign(
        self,
        campaign: str,
        customers: List[Dict[str, Any]],
        criteria: Dict[str, Any],
        ltv_basis: str,
        sales_type: str,
        holdout_pct: int,
        promocode: Optional[str] = None,
        notes: Optional[str] = None,
        overwrite: bool = False,
    ) -> Dict[str, Any]:
        """
        Record who was in a campaign — target and holdout alike — at export time.

        The eligible population shifts daily, so the same segmentation query run
        after the send returns a different set of people. Freezing the roster is
        what makes the campaign measurable at all: the holdout recorded here is
        the only control group that will exist.

        Re-freezing an existing campaign is refused unless ``overwrite`` is set,
        so a roster cannot be silently rewritten after the file has gone out.

        Args:
            campaign: Campaign slug; the primary key.
            customers: Rows from get_sms_segments (needs include_customers).
            criteria: Threshold snapshot, stored as JSON for the record.
            ltv_basis: Which LTV drove the tiering.
            sales_type: retail / b2b / all.
            holdout_pct: Percent withheld, for the record.
            promocode: Optional code, if the campaign uses direct attribution.
            notes: Free-text note.
            overwrite: Replace an existing roster instead of refusing.

        Returns:
            Dict with the campaign and its per-tier target/holdout counts.

        Raises:
            ValueError: If the campaign exists and overwrite is False, or if
                customers is empty (an empty roster measures nothing).
        """
        if not customers:
            raise SmsCampaignRefused(
                "refusing to freeze an empty roster — nothing could be measured",
                "audience_empty",
            )

        async with self._sms_tx() as tx:
            exists = await tx.one(
                "SELECT sent_at FROM {campaigns} WHERE campaign = ?", [campaign]
            )

            if exists is not None:
                if not overwrite:
                    raise SmsCampaignRefused(
                        f"campaign {campaign!r} is already frozen — pass overwrite "
                        f"to replace it, or use a new campaign name",
                        "already_frozen", campaign=campaign,
                    )
                if exists[0] is not None:
                    raise SmsCampaignRefused(
                        f"campaign {campaign!r} was already sent on {exists[0]} — "
                        f"its roster is the control group and cannot be rewritten",
                        "roster_sent", campaign=campaign, sentAt=_iso(exists[0]),
                    )
                await tx.none(
                    "DELETE FROM {members} WHERE campaign = ?", [campaign])
                # The delete carries the check the SELECT above made. Under
                # Postgres another connection can claim the campaign for
                # sending between the two statements; a plain DELETE then
                # removed the claimed row, the re-freeze left the campaign
                # unclaimed while its old roster was being messaged, and a
                # second send could take the new one. A claim that committed
                # first makes this delete match nothing, and the whole
                # re-freeze — members already deleted above — rolls back.
                replaced = await tx.one(
                    "DELETE FROM {campaigns} WHERE campaign = ? AND sent_at IS NULL "
                    "RETURNING campaign",
                    [campaign],
                )
                if replaced is None:
                    raise SmsCampaignRefused(
                        f"campaign {campaign!r} was claimed for sending while "
                        f"being re-frozen — its roster is the control group and "
                        f"cannot be rewritten",
                        "claimed_while_refreezing", campaign=campaign,
                    )

            await tx.none(
                """
                INSERT INTO {campaigns}
                    (campaign, ltv_basis, sales_type, holdout_pct, criteria,
                     promocode, notes)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [campaign, ltv_basis, sales_type, holdout_pct,
                 json.dumps(criteria, ensure_ascii=False), promocode, notes],
            )

            await tx.many(
                """
                INSERT INTO {members}
                    (campaign, buyer_id, phone, tier, assignment, orders_at_export,
                     revenue_ltv_at_export, margin_ltv_at_export, recency_at_export)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    [campaign, c["buyerId"], c["phone"], c["tier"], c["assignment"],
                     c["orders"], c["revenueLtv"], c["marginLtv"], c["recencyDays"]]
                    for c in customers
                ],
            )

            rows = await tx.all(
                """
                SELECT tier,
                       COUNT(*) AS total,
                       COUNT(*) FILTER (WHERE assignment = 'target') AS target,
                       COUNT(*) FILTER (WHERE assignment = 'holdout') AS holdout
                FROM {members}
                WHERE campaign = ?
                GROUP BY tier
                """,
                [campaign],
            )

        tier_order = {SINGLE_GROUP_NAME: 0, "VIP": 0, "CORE": 1, "REACTIVATION": 2}
        segments = [
            {"tier": t, "total": total, "target": target, "holdout": holdout}
            for t, total, target, holdout in
            sorted(rows, key=lambda r: tier_order.get(r[0], 9))
        ]
        return {
            "campaign": campaign,
            "ltvBasis": ltv_basis,
            "promocode": promocode,
            "frozen": True,
            "segments": segments,
            "totals": {
                "customers": sum(s["total"] for s in segments),
                "target": sum(s["target"] for s in segments),
                "holdout": sum(s["holdout"] for s in segments),
            },
        }

    async def mark_sms_campaign_sent(
        self,
        campaign: str,
        sent_at: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """
        Record when the file actually went to the SMS provider.

        Results are measured from this date, not from the export date — the two
        can differ by days, and attributing purchases to the wrong window is the
        easiest way to manufacture a result that is not there.

        Raises:
            ValueError: If the campaign does not exist.
        """
        row = await self._sms_run(
            "SELECT sent_at FROM {campaigns} WHERE campaign = ?", [campaign],
            mode="one",
        )
        if row is None:
            raise ValueError(f"campaign {campaign!r} is not frozen")

        # A campaign the gateway sent carries its own send time, written by
        # `record_sms_send` with the message ids. Overwriting it by hand moved
        # the window every result is measured from; refusing here is what
        # keeps "mark sent" for the campaign that left as a file, which is
        # what it was built for.
        updated = await self._sms_run(
            "UPDATE {campaigns} SET sent_at = ? WHERE campaign = ? "
            "AND NOT EXISTS (SELECT 1 FROM {members} m "
            "                WHERE m.campaign = ? AND m.message_id IS NOT NULL) "
            "RETURNING sent_at",
            [sent_at or datetime.now(), campaign, campaign], mode="one",
        )
        if updated is None:
            raise ValueError(
                f"campaign {campaign!r} was sent through the gateway; its send "
                f"time was recorded by the send itself and is not set by hand"
            )
        sent = updated[0] if updated else None

        return {
            "campaign": campaign,
            "sentAt": sent.isoformat() if sent else None,
            "previouslySentAt": row[0].isoformat() if row[0] else None,
        }

    async def get_sms_campaign_targets(self, campaign: str) -> List[Dict[str, Any]]:
        """
        Claim the campaign and hand back the phones to message.

        Stamping ``sent_at`` here, before a single message leaves, is the whole
        point. It used to be written only after the gateway had taken the last
        batch, which left the campaign unclaimed for the entire length of the
        send — and a send of thousands takes minutes. Two requests could both
        read "not sent yet" and both go, which is exactly what happened: a
        roster of 5,550 went out twice because a client-side timeout made the
        operator press send again while the first call was still running.

        The claim is **one conditional UPDATE**, not a read followed by a
        write. It used to be the latter, which was safe only because DuckDB
        admits a single writer and serialised the pair; against a connection
        pool two callers can interleave a read-then-write and both win, which
        is precisely the incident this guard exists for. `WHERE sent_at IS
        NULL` makes the claim atomic on either engine, and the row it returns
        is the proof of who got it.

        Callers that end up sending nothing must hand it back with
        :meth:`release_sms_campaign`, or the campaign is stuck.

        Raises:
            ValueError: If the campaign is unknown or already claimed.
        """
        claimed = await self._sms_run(
            "UPDATE {campaigns} SET sent_at = ? "
            "WHERE campaign = ? AND sent_at IS NULL RETURNING campaign",
            [datetime.now(), campaign], mode="one",
        )
        if claimed is None:
            # Nothing was claimed, and the two reasons need different words.
            camp = await self._sms_run(
                "SELECT sent_at FROM {campaigns} WHERE campaign = ?", [campaign],
                mode="one",
            )
            if camp is None:
                raise SmsCampaignRefused(
                    f"campaign {campaign!r} is not frozen", "not_frozen", campaign=campaign,
                )
            raise SmsCampaignRefused(
                f"campaign {campaign!r} was already sent on {camp[0]} — "
                f"sending twice would double-message the roster",
                "already_sent", campaign=campaign, sentAt=_iso(camp[0]),
            )

        rows = await self._sms_run(
            """
            SELECT buyer_id, phone, tier
            FROM {members}
            WHERE campaign = ? AND assignment = 'target'
            ORDER BY buyer_id
            """,
            [campaign],
        )

        return [{"buyerId": r[0], "phone": r[1], "tier": r[2]} for r in rows]

    async def release_sms_campaign(self, campaign: str) -> None:
        """
        Hand a claimed campaign back, for when nothing was actually sent.

        Only safe when no message left: clearing the stamp makes the campaign
        sendable again, which is a double-send if anything did go out.
        """
        await self._sms_run(
            "UPDATE {campaigns} SET sent_at = NULL WHERE campaign = ?",
            [campaign], mode="none",
        )

    async def find_sms_send_conflicts(
        self, campaign: str, now: Optional[datetime] = None,
    ) -> List[Dict[str, Any]]:
        """
        Other campaigns sent recently to people this one is about to message.

        Asked after the claim, with this campaign's own ``sent_at`` already
        stamped. That order is what makes two operators safe: each claim is
        committed before either looks, so two overlapping campaigns sent at the
        same moment each see the other and both are refused, where a check
        taken before the claim would let both through.

        Two kinds of overlap, and they are not equally negotiable:

        * a phone in the other campaign's **control** arm is always a conflict.
          Messaging it destroys that campaign's only baseline, and no
          declaration here can give it back;
        * a phone in the other campaign's **target** arm is a conflict unless
          this campaign is a declared follow-up of that one, or both follow up
          the same campaign. A follow-up to the same people is the point of a
          follow-up; a second campaign under another name is a double charge
          and a double message nobody decided on.

        Matched on the phone, because the phone is what receives the message —
        one person can sit under two buyer records, and a buyer id would let
        the second record through. Any other campaign whose ``sent_at`` falls
        inside :data:`SMS_RECENT_CAMPAIGN_HOURS` counts, including one claimed
        and still at the gateway: ``sent_at`` is stamped by the claim, before a
        message id exists.

        Returns one entry per (campaign, arm) that conflicts, newest first:
        ``{"campaign", "sentAt", "arm": "target" | "control", "people"}``.
        """
        since = (now or datetime.now()) - timedelta(hours=SMS_RECENT_CAMPAIGN_HOURS)

        own = await self._sms_run(
            "SELECT criteria FROM {campaigns} WHERE campaign = ?", [campaign],
            mode="one",
        )
        root = follow_up_root(_load_json(own[0])) if own else None

        # The other campaign's criteria come back as text and are read here,
        # not with a JSON operator: DuckDB and PostgreSQL spell those
        # differently, and a handful of rows does not need the database's help.
        rows = await self._sms_run(
            """
            SELECT o.campaign, o.sent_at, o.criteria, om.assignment,
                   COUNT(DISTINCT me.phone) AS people
            FROM {members} me
            JOIN {members} om
              ON om.phone = me.phone AND om.campaign <> me.campaign
            JOIN {campaigns} o ON o.campaign = om.campaign
            WHERE me.campaign = ? AND me.assignment = 'target'
              AND o.sent_at IS NOT NULL AND o.sent_at >= ?
            GROUP BY o.campaign, o.sent_at, o.criteria, om.assignment
            ORDER BY o.sent_at DESC, o.campaign, om.assignment
            """,
            [campaign, since],
        )

        conflicts = []
        for other, sent_at, criteria, assignment, people in rows:
            if assignment == "target" and root is not None and (
                other == root or follow_up_root(_load_json(criteria)) == root
            ):
                continue
            conflicts.append({
                "campaign": other,
                "sentAt": sent_at.isoformat() if sent_at else None,
                "arm": "control" if assignment == "holdout" else "target",
                "people": int(people),
            })
        return conflicts

    async def get_sms_follow_up_audience(
        self,
        root: str,
        campaign: str = "default",
        include_customers: bool = False,
        limit: int = 20000,
    ) -> Dict[str, Any]:
        """
        The people a follow-up to ``root`` would message, in the segments' shape.

        Exactly ``root``'s target arm, restricted to the members whose message
        the gateway accepted, minus anyone who has opted out since — matched on
        buyer and on phone, the same rule the segmentation applies — and minus
        anyone who has bought since ``root`` went out, matched the way
        ``root``'s results match a purchase to a recipient. Nothing
        else: no window, no tiers, no filters, and no holdout of its own. A
        follow-up is the same campaign sent twice on purpose, so it is measured
        on ``root``'s control, which is why that control is never in this
        roster and why ``holdoutPct`` is 0.

        Shaped like :meth:`get_sms_segments` so the preview and the freeze go
        through one function and cannot disagree about who is in it. The
        figures per member are the ones frozen with ``root``: what those people
        looked like when they were chosen, which is what a follow-up is.

        Raises:
            ValueError: ``root`` is unknown ("not frozen"), has not been sent,
                or is itself a follow-up — followers always point at the root,
                so "which campaign is this measured on" has one answer.
        """
        camp = await self._sms_run(
            "SELECT sent_at, criteria, ltv_basis, sales_type"
            " FROM {campaigns} WHERE campaign = ?",
            [root], mode="one",
        )
        if camp is None:
            raise SmsCampaignRefused(
                f"campaign {root!r} is not frozen", "not_frozen", campaign=root,
            )
        sent_at, criteria, ltv_basis, sales_type = camp
        if sent_at is None:
            raise SmsCampaignRefused(
                f"campaign {root!r} has not been sent — a follow-up goes to the "
                f"people the first message reached",
                "follow_up_root_unsent", root=root,
            )
        parent = follow_up_root(_load_json(criteria))
        if parent is not None:
            raise SmsCampaignRefused(
                f"campaign {root!r} is itself a follow-up of {parent!r} — point "
                f"this one at {parent!r}, the campaign both are measured on",
                "follow_up_of_follow_up", root=root, parent=parent,
            )

        # `bought`: a purchase since the root went out, by the rule its
        # results count one with (`get_sms_campaign_results`) — the member's
        # own record and every record carrying the same last nine digits of
        # the phone, a line of an order that is not a return, on a source
        # that counts as revenue, ordered at or after the send. Up to now
        # rather than within the results' window, because the follow-up goes
        # out now. A reminder that the offer is ending is not news to
        # somebody who has already taken it, and the owner asked for them to
        # be left out (2026-11-29, the Black Friday follow-up).
        rows = await self._sms_run(
            "WITH rejected_numbers AS (" + _REJECTED_NUMBERS_SQL + "),"
            """
            linked AS (
                SELECT m.buyer_id AS member_id, b.id AS buyer_id
                FROM {members} m
                JOIN {buyers} b
                  ON right(regexp_replace(b.phone, '[^0-9]', '', 'g'), 9)
                   = right(m.phone, 9)
                WHERE m.campaign = ? AND m.assignment = 'target'
                UNION  -- the member's own record, even with no usable phone
                SELECT buyer_id, buyer_id FROM {members}
                WHERE campaign = ? AND assignment = 'target'
            ),
            bought AS (
                SELECT DISTINCT lk.member_id
                FROM linked lk
                JOIN {lines} ol ON ol.buyer_id = lk.buyer_id
                WHERE NOT ol.is_return
                  AND ol.is_active_source
                  AND ol.ordered_at >= ?
            )
            SELECT m.buyer_id, m.phone, m.tier, m.orders_at_export,
                   m.revenue_ltv_at_export, m.margin_ltv_at_export,
                   m.recency_at_export,
                   -- The gateway took it: it gave the message an id, or a
                   -- repair recorded the member as accepted without one.
                   -- black-friday-2026-11-26's first batch of 5 000 timed out
                   -- on our side and was sent anyway, and 782 of its ids
                   -- could not be matched back. Its results count those
                   -- people as messaged, so a follow-up of it does too.
                   (m.message_id IS NOT NULL
                    OR m.delivery_status = 'Accepted') AS accepted,
                   NOT EXISTS (
                       SELECT 1 FROM {optouts} o
                       WHERE o.channel = 'sms'
                         AND (o.buyer_id = m.buyer_id OR o.phone = m.phone)
                   ) AS subscribed,
                   -- Joined, not asked with NOT EXISTS: see the audience query.
                   r.rejected_phone IS NULL AS reachable,
                   bt.member_id IS NULL AS not_bought
            FROM {members} m
            LEFT JOIN rejected_numbers r ON r.rejected_phone = m.phone
            LEFT JOIN bought bt ON bt.member_id = m.buyer_id
            WHERE m.campaign = ? AND m.assignment = 'target'
            ORDER BY m.buyer_id
            """,
            [root, root, sent_at, root],
        )

        root_targets = len(rows)
        accepted = [r for r in rows if r[7]]
        subscribed = [r for r in accepted if r[8]]
        # The gateway rejected the number in two campaigns — this one may be
        # one of them: the audience leaves it out, and so does a follow-up.
        reachable = [r for r in subscribed if r[9]]
        kept = [r for r in reachable if r[10]]

        tiers: Dict[str, Dict[str, Any]] = {}
        customers = []
        for (buyer_id, phone, tier, orders, revenue_ltv, margin_ltv, recency,
             _accepted, _subscribed, _reachable, _not_bought) in kept:
            ltv = revenue_ltv if ltv_basis == "revenue" else margin_ltv
            stats = tiers.setdefault(tier, {
                "tier": tier, "total": 0, "target": 0, "holdout": 0,
                "ltv": 0.0, "revenue": 0.0, "margin": 0.0,
                "_recency_sum": 0, "_orders_sum": 0,
            })
            stats["total"] += 1
            stats["target"] += 1
            stats["ltv"] += float(ltv or 0)
            stats["revenue"] += float(revenue_ltv or 0)
            stats["margin"] += float(margin_ltv or 0)
            stats["_recency_sum"] += recency or 0
            stats["_orders_sum"] += orders or 0

            if include_customers and len(customers) < limit:
                customers.append({
                    "buyerId": buyer_id,
                    "phone": phone,
                    "tier": tier,
                    "assignment": "target",
                    "orders": orders,
                    "ltv": float(ltv or 0),
                    "revenueLtv": float(revenue_ltv or 0),
                    "marginLtv": float(margin_ltv or 0),
                    "recencyDays": recency,
                })

        tier_order = {SINGLE_GROUP_NAME: 0, "VIP": 0, "CORE": 1, "REACTIVATION": 2}
        segments = []
        for stats in sorted(tiers.values(), key=lambda s: tier_order.get(s["tier"], 9)):
            total = stats["total"]
            segments.append({
                "tier": stats["tier"],
                "total": total,
                "target": stats["target"],
                "holdout": 0,
                "totalLtv": round(stats["ltv"], 2),
                "avgLtv": round(stats["ltv"] / total, 2) if total else 0,
                "totalRevenue": round(stats["revenue"], 2),
                "totalMargin": round(stats["margin"], 2),
                "marginPct": round(100.0 * stats["margin"] / stats["revenue"], 1)
                             if stats["revenue"] else None,
                "avgOrders": round(stats["_orders_sum"] / total, 2) if total else 0,
                "avgRecencyDays": round(stats["_recency_sum"] / total) if total else 0,
            })

        return {
            "campaign": campaign,
            "salesType": sales_type,
            "ltvBasis": ltv_basis,
            "followUpOf": root,
            "criteria": {
                FOLLOW_UP_KEY: root,
                "rootSentAt": sent_at.isoformat(),
                # Whoever bought since `rootSentAt` is not in this roster. A
                # follow-up frozen before 2026-11-29 lacks the key, and its
                # roster kept them.
                "excludesBoughtSinceRoot": True,
                "ltvBasis": ltv_basis,
                "holdoutPct": 0,
            },
            "funnel": [
                {"stage": "rootTarget", "remaining": root_targets},
                {"stage": "accepted", "remaining": len(accepted)},
                {"stage": "subscribed", "remaining": len(subscribed)},
                {"stage": "reachable", "remaining": len(reachable)},
                {"stage": "notBought", "remaining": len(kept)},
            ],
            "segments": segments,
            "totals": {"customers": len(kept), "target": len(kept), "holdout": 0},
            "customers": customers if include_customers else [],
            "truncated": include_customers and len(kept) > limit,
        }

    async def record_sms_send(
        self,
        campaign: str,
        accepted: Dict[int, str],
        stoplisted: List[int],
        failed: Dict[int, str],
        sent_at: Optional[datetime] = None,
        message_text: Optional[str] = None,
        message_parts: Optional[int] = None,
        price_per_part: Optional[float] = None,
        *,
        uncertain: Sequence[int] = (),
        final: bool = True,
        resend: bool = False,
    ) -> Dict[str, Any]:
        """
        Store the gateway's answer and stamp the campaign as sent.

        ``accepted`` maps buyer_id to the gateway's message id, ``stoplisted``
        lists buyers the gateway refused because they opted out, and ``failed``
        maps buyer_id to a status string for everything else.

        While a send is under way the route calls this once per batch with
        ``final=False``. At the end it calls it once more with ``final=True``
        and everything the gateway answered. Each batch is written the moment
        its answer comes back. If the request then dies, the roster still says
        how far the send got, and delivery reports find their message ids on
        the first try. ``final=False`` writes the members only.
        ``final=True`` also marks everyone still unanswered as NotSent and
        stamps the campaign.

        Every member write only fills what is still empty. The final call
        repeats batches that are already written. By then a delivery report
        may have replaced 'Accepted' with DELIVRD, and writing 'Accepted' again
        would erase it.

        ``uncertain`` lists buyers whose batch went up with no answer back: a
        read timeout or a 5xx. The gateway may have sent them, and on
        2026-11-26 it did. They are marked 'OutcomeUnknown', which keeps them
        out of the NotSent sweep, so nothing that sends to "whoever was never
        messaged" can reach someone who may already have the message. They
        count as recipients and in the cost: that reading cannot understate
        what was spent.

        ``resend=True`` is the final write of sending the rest
        (`send-rest`). Its recipients and cost are added to what the campaign
        already recorded. The send time, text and tariff stay as the first send
        wrote them: results are measured from the first send.

        Stoplisted buyers are also written to marketing_optouts: the provider
        already refuses to deliver to them, and without a record of our own they
        would be re-selected by every future export.

        ``message_text``, ``message_parts`` and ``price_per_part`` record what
        the send cost. The total is ``accepted × parts × price``, computed from
        what the gateway actually took rather than from the roster — a send that
        dies partway bills for what left, not for what was planned. Passing them
        is optional so a caller that only wants the roster stamped still can,
        but without them the results page cannot say whether the campaign paid
        for itself.
        """
        async with self._sms_tx() as tx:
            # Batched rather than one statement per recipient: a send is up to
            # 5,000 people, and against a connection pool that was 5,000 round
            # trips where DuckDB paid none.
            if accepted:
                await tx.many(
                    """
                    UPDATE {members}
                    SET message_id = ?, delivery_status = 'Accepted'
                    WHERE campaign = ? AND buyer_id = ?
                      AND message_id IS NULL AND delivery_status IS NULL
                    """,
                    [[message_id, campaign, buyer_id]
                     for buyer_id, message_id in accepted.items()],
                )

            if failed:
                await tx.many(
                    """
                    UPDATE {members}
                    SET delivery_status = ?, delivered = FALSE
                    WHERE campaign = ? AND buyer_id = ?
                      AND delivery_status IS NULL
                    """,
                    [[status, campaign, buyer_id]
                     for buyer_id, status in failed.items()],
                )

            if uncertain:
                await tx.many(
                    """
                    UPDATE {members}
                    SET delivery_status = 'OutcomeUnknown'
                    WHERE campaign = ? AND buyer_id = ?
                      AND message_id IS NULL AND delivery_status IS NULL
                    """,
                    [[campaign, buyer_id] for buyer_id in uncertain],
                )

            if stoplisted:
                await tx.many(
                    """
                    UPDATE {members}
                    SET delivery_status = 'Stoplist', delivered = FALSE
                    WHERE campaign = ? AND buyer_id = ?
                      AND delivery_status IS NULL
                    """,
                    [[campaign, buyer_id] for buyer_id in stoplisted],
                )
                await tx.many(
                    """
                    INSERT INTO {optouts}
                        (buyer_id, channel, phone, reason, source)
                    SELECT ?, 'sms', phone, 'stoplist', 'turbosms'
                    FROM {members}
                    WHERE campaign = ? AND buyer_id = ?
                    -- The gateway is where a phone-less manual opt-out finally
                    -- gets its number; see add_marketing_optout.
                    ON CONFLICT (buyer_id, channel) DO UPDATE
                        SET phone = COALESCE(EXCLUDED.phone, {optouts}.phone)
                    """,
                    [[buyer_id, campaign, buyer_id] for buyer_id in stoplisted],
                )

            if not final:
                return {
                    "campaign": campaign,
                    "accepted": len(accepted),
                    "stoplisted": len(stoplisted),
                    "failed": len(failed),
                }

            # Whoever the gateway never answered for was never messaged. A send
            # that dies partway leaves them behind, and they must not sit in the
            # target arm unable to respond to a message they never got.
            #
            # The results already exclude this status — but nothing wrote it.
            # It existed only because a roster was repaired by hand after the
            # fact, which meant the exclusion was dead code resting on a manual
            # step. A member with neither a message id nor a status is exactly
            # the one nobody heard about.
            not_sent = await tx.all(
                """
                UPDATE {members}
                SET delivery_status = 'NotSent', delivered = FALSE
                WHERE campaign = ? AND assignment = 'target'
                  AND message_id IS NULL AND delivery_status IS NULL
                RETURNING buyer_id
                """,
                [campaign],
            )

            # The cost is recorded here, from what actually left, rather than
            # estimated later from the roster: only the gateway knows how many
            # it accepted, and only this moment knows the tariff in force. A
            # batch with no answer is counted as sent. The gateway has sent
            # such a batch before, and this way the cost is never understated.
            sent = len(accepted) + len(uncertain)
            cost_total = (
                round(sent * message_parts * price_per_part, 2)
                if message_parts and price_per_part is not None
                else None
            )
            if resend:
                await tx.none(
                    """
                    UPDATE {campaigns}
                    SET recipients_sent = COALESCE(recipients_sent, 0) + ?,
                        cost_total = COALESCE(cost_total, 0) + ?
                    WHERE campaign = ?
                    """,
                    [sent, cost_total or 0, campaign],
                )
            else:
                await tx.none(
                    """
                    UPDATE {campaigns}
                    SET sent_at = ?, message_text = ?, message_parts = ?,
                        recipients_sent = ?, price_per_part = ?, cost_total = ?
                    WHERE campaign = ?
                    """,
                    [sent_at or datetime.now(), message_text, message_parts,
                     sent, price_per_part, cost_total, campaign],
                )

        return {
            "campaign": campaign,
            "accepted": len(accepted),
            "stoplisted": len(stoplisted),
            "failed": len(failed),
            "notSent": len(not_sent),
        }

    async def get_sms_campaign_message(self, campaign: str) -> Optional[Dict[str, Any]]:
        """When the campaign went out and with what text, or None if not frozen.

        Sending the rest of a send that broke off reuses this text: one
        campaign is one message, whoever received it in which batch.
        """
        row = await self._sms_run(
            "SELECT sent_at, message_text, message_parts FROM {campaigns} "
            "WHERE campaign = ?",
            [campaign], mode="one",
        )
        if row is None:
            return None
        values = cast(Sequence[Any], row)
        return {
            "sentAt": values[0].isoformat() if values[0] else None,
            "messageText": values[1],
            "messageParts": values[2],
        }

    async def get_sms_campaign_sent(self, campaign: str) -> Optional[Dict[str, Any]]:
        """What the promotion a send records needs (`core.promo_from_sms`),
        or None if the campaign is not frozen.

        `sentAt` (an aware moment, None before a send), the text it went
        with, the campaign it follows up (`followUpOf`, None for one of its
        own) and how many of its messages the gateway accepted — read off the
        roster as `get_sms_send_progress` counts them, so a send and the rest
        sent after it count together.
        """
        row = await self._sms_run(
            """
            SELECT c.sent_at, c.message_text, c.criteria,
                   (SELECT COUNT(*) FROM {members} m
                     WHERE m.campaign = c.campaign
                       AND (m.message_id IS NOT NULL
                            OR m.delivery_status = 'Accepted')) AS accepted
            FROM {campaigns} c
            WHERE c.campaign = ?
            """,
            [campaign], mode="one",
        )
        if row is None:
            return None
        values = cast(Sequence[Any], row)
        return {
            "sentAt": values[0],
            "messageText": values[1],
            "followUpOf": follow_up_root(_load_json(values[2])),
            "accepted": int(values[3] or 0),
        }

    async def claim_sms_resend(self, campaign: str) -> List[Dict[str, Any]]:
        """Take the targets a send never reached, to send them the rest.

        One statement, so two presses cannot both take the same people. The
        second finds nobody left at NotSent. The taken targets go back to
        unanswered, as if a send had just started on them. The send's final
        write then marks whoever still got no answer as NotSent again.
        OutcomeUnknown is never taken: the gateway may already have sent
        those people the message.
        """
        rows = await self._sms_run(
            """
            UPDATE {members}
            SET delivery_status = NULL, delivered = NULL
            WHERE campaign = ? AND assignment = 'target'
              AND delivery_status = 'NotSent' AND message_id IS NULL
            RETURNING buyer_id, phone
            """,
            [campaign],
        )
        # Ordered the way the first send ordered its roster.
        taken = cast(List[Sequence[Any]], rows or [])
        return sorted(
            ({"buyerId": r[0], "phone": r[1]} for r in taken),
            key=lambda t: t["buyerId"],
        )

    async def get_sms_send_progress(self, campaign: str) -> Dict[str, Any]:
        """How far a send has got, read off the roster.

        The send writes each batch's answer as soon as it comes back, so the
        roster is the progress. A target with neither a message id nor a status
        has not been answered for yet. The page polls this while a send is
        under way, which is why it returns counts only: no name or number
        leaves.
        """
        row = await self._sms_run(
            """
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (
                    WHERE message_id IS NULL AND delivery_status IS NULL
                ) AS pending,
                COUNT(*) FILTER (
                    WHERE message_id IS NOT NULL OR delivery_status = 'Accepted'
                ) AS accepted,
                COUNT(*) FILTER (WHERE delivery_status = 'Stoplist') AS stoplisted,
                COUNT(*) FILTER (
                    WHERE delivery_status = 'OutcomeUnknown'
                ) AS uncertain,
                COUNT(*) FILTER (WHERE delivery_status = 'NotSent') AS not_sent,
                (SELECT sent_at FROM {campaigns} WHERE campaign = ?) AS sent_at
            FROM {members}
            WHERE campaign = ? AND assignment = 'target'
            """,
            [campaign, campaign],
            mode="one",
        )
        if row is None or not row[0]:
            raise ValueError(f"campaign {campaign!r} has no target recipients")
        # `mode="one"` returns one row; `_sms_run` is typed for every mode.
        values = cast(Sequence[Any], row)
        total, pending, accepted, stoplisted, uncertain, not_sent = (
            int(v) for v in values[:6]
        )
        sent_at = values[6]
        return {
            "campaign": campaign,
            "total": total,
            # Answered for, one way or another: what the progress bar shows.
            "done": total - pending,
            "pending": pending,
            "accepted": accepted,
            "stoplisted": stoplisted,
            "failed": total - pending - accepted - stoplisted - uncertain - not_sent,
            "uncertain": uncertain,
            "notSent": not_sent,
            "sentAt": sent_at.isoformat() if sent_at else None,
        }

    async def record_sms_delivery(
        self,
        message_id: str,
        status: str,
        delivered: Optional[bool],
        delivered_at: Optional[datetime] = None,
        *,
        event_id: str,
    ) -> bool:
        """
        Apply one delivery report. Returns False if the message id is unknown.

        ``delivered=None`` means the operator has not reported a final state
        yet, so the flag is left untouched rather than guessed at.

        Delivery is terminal: a report that would flip a message already
        reported ``delivered=True`` to a failure, or reopen it with a non-final
        status, is dropped. That keeps the campaign's ground truth intact
        against a reordered or duplicated gateway callback. A ``True`` report
        always applies, so the Sent -> DELIVRD upgrade and the gateway's
        idempotent retries are untouched. The row still exists either way, so
        the caller still learns the id is known and can acknowledge the
        callback.

        ``event_id`` is the gateway event this report arrived under, and it is
        the reason this is not a free write. The webhook signature covers the
        event id and nothing else, so the caller proves it knew the secret and
        proves nothing about which message it is reporting on. The first report
        under an event id binds that id to its message; a later one naming a
        different message is a captured pair re-pointed at somebody else and
        raises ``DlrEventRebound``. Keyword-only and required so it cannot be
        left off by accident — a binding a caller can silently skip is not one.

        The **status** is deliberately not bound. A gateway that re-renders
        current state when it retries would then contradict its own first
        attempt, and rejecting a legitimate retry is worse than what this
        defends against: the gateway tries nine times over 4.5 hours and offers
        no replay. The terminal-delivery rule above is what guards the status.
        """
        async with self._sms_tx() as tx:
            # The binding and the write share one transaction. They always
            # should have: an event id spent without its write, or a write
            # without its id spent, both leave the pair re-pointable — and the
            # pair never expires, because the scheme carries no nonce.
            # Insert first, read second — never check-then-insert. Under
            # Postgres two concurrent callbacks carrying one captured event id
            # and two different message ids both read "not bound", one insert
            # won, the other's ON CONFLICT DO NOTHING did nothing, and the
            # loser went on to write its message anyway: the binding stopped
            # the second *binding*, not the second *write*. Inserting first
            # makes the loser's read see the winner's row and refuse.
            #
            # Bound even for a message id the roster does not know: an event
            # spent against nothing must still be spent, or the pair stays
            # re-pointable.
            await tx.none(
                "INSERT INTO {dlr_events} (event_id, message_id) VALUES (?, ?)"
                " ON CONFLICT DO NOTHING",
                [event_id, message_id],
            )
            bound = await tx.one(
                "SELECT message_id FROM {dlr_events} WHERE event_id = ?",
                [event_id],
            )
            if bound is not None and bound[0] != message_id:
                raise DlrEventRebound(event_id, bound[0], message_id)

            if delivered is True:
                await tx.none(
                    """
                    UPDATE {members}
                    SET delivery_status = ?, delivered = ?, delivered_at = ?
                    WHERE message_id = ?
                    """,
                    [status, True, delivered_at or datetime.now(), message_id],
                )
            elif delivered is False:
                await tx.none(
                    """
                    UPDATE {members}
                    SET delivery_status = ?, delivered = ?, delivered_at = ?
                    WHERE message_id = ?
                      AND (delivered IS NULL OR delivered = FALSE)
                    """,
                    [status, False, delivered_at or datetime.now(), message_id],
                )
            else:
                await tx.none(
                    """
                    UPDATE {members} SET delivery_status = ?
                    WHERE message_id = ?
                      AND (delivered IS NULL OR delivered = FALSE)
                    """,
                    [status, message_id],
                )

            found = (await tx.one(
                "SELECT COUNT(*) FROM {members} WHERE message_id = ?",
                [message_id],
            ))[0]

        return bool(found)

    async def add_marketing_optout(
        self,
        buyer_id: int,
        phone: Optional[str] = None,
        reason: str = "manual",
        source: str = "dashboard",
        channel: str = "sms",
    ) -> Dict[str, Any]:
        """Record that a customer asked not to receive marketing on this channel.

        A repeat only ever *adds* the phone, and only when the stored row has
        none. The refusal usually arrives before the number does — opted out by
        buyer id off the CRM screen, with the number turning up on the next
        send's stoplist — and until it lands the phone column suppresses
        nothing, so the same person under a second buyer record keeps being
        selected. Overwriting a phone already there is the opposite mistake: it
        would move one person's suppression onto another's number, on a write
        with no undo. Everything else is left as first written, because the
        first refusal is the fact and its `source` is who to ask about it.
        """
        await self._sms_run(
            """
            INSERT INTO {optouts} (buyer_id, channel, phone, reason, source)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (buyer_id, channel) DO UPDATE
                SET phone = COALESCE(EXCLUDED.phone, {optouts}.phone)
            """,
            [buyer_id, channel, phone, reason, source], mode="none",
        )
        total = (await self._sms_run(
            "SELECT COUNT(*) FROM {optouts} WHERE channel = ?", [channel], mode="one",
        ))[0]

        return {"buyerId": buyer_id, "channel": channel, "totalOptouts": total}

    async def get_sms_campaign_results(
        self,
        campaign: str,
        window_days: int = 30,
        delivered_only: bool = False,
    ) -> Dict[str, Any]:
        """
        Measure a campaign: what the messaged group did versus the control.

        By default every roster member counts, delivered or not. That is the
        intention-to-treat reading, and it is the one that is actually a clean
        randomised comparison: it answers "what did running this campaign do".

        ``delivered_only`` drops from the target arm the recipients the gateway
        actively refused. It is tempting — a refused number cannot have
        responded, so including them drags the lift down — but it is NOT an
        equivalent comparison. Unreachable customers are removed from the
        target arm while their counterparts stay in the control arm, and if
        unreachable people buy at a different rate the difference is biased.
        Read it as an optimistic bound, not as the result.

        It deliberately keeps recipients with no delivery report at all. A
        receipt that never arrived is not a failed delivery, and since the
        provider's webhook does not reach us most receipts never arrive.

        Either way the target group's delivery counts come back, so the size of
        the problem is visible instead of implied.

        Counts purchases in the ``window_days`` after the send, for the frozen
        roster only, and compares target against holdout per tier. The raw
        conversion of the target group on its own is not a result — most of it
        would have happened anyway. The difference is the result.

        Args:
            campaign: Campaign slug.
            window_days: Days after the send to attribute purchases to.

        Returns:
            Per-tier and overall comparison, plus promo-code counts when the
            campaign carried one.

        Raises:
            ValueError: If the campaign is unknown or has no send date — an
                unsent campaign has no window to measure over.
        """
        camp = await self._sms_run(
            "SELECT sent_at, promocode, ltv_basis, holdout_pct, cost_total, criteria"
            " FROM {campaigns} WHERE campaign = ?", [campaign], mode="one",
        )
        if camp is None:
            raise ValueError(f"campaign {campaign!r} is not frozen")
        sent_at, promocode, ltv_basis, holdout_pct, cost_total, criteria = camp
        if sent_at is None:
            raise ValueError(
                f"campaign {campaign!r} has no send date — mark it sent before "
                f"measuring, or results would cover an arbitrary window"
            )

        rows = await self._sms_run(
            f"""
            WITH linked AS (
                -- Every customer record that is the same person as a roster
                -- member, matched on the phone the message went to.
                --
                -- Responding to the campaign is itself a way to acquire a
                -- second customer record: the recipient follows the link,
                -- checks out on the storefront, and a fresh buyer row is
                -- created because the name is spelled differently
                -- ("Наталія Дяків" against "Дяків Наталія"). Matching the
                -- purchase back by buyer_id then misses it. On the first
                -- real campaign that hid 6 of 55 responses, ~27 700 UAH,
                -- every one of them in the target arm — the arm is the only
                -- one holding a link to click, so the loss is one-sided and
                -- always understates the campaign.
                --
                -- Last nine digits, because the roster stores 380XXXXXXXXX
                -- and buyers may carry a +, spaces or brackets.
                SELECT m.buyer_id AS member_id, b.id AS buyer_id
                FROM {{members}} m
                JOIN {{buyers}} b
                  ON right(regexp_replace(b.phone, '[^0-9]', '', 'g'), 9)
                   = right(m.phone, 9)
                WHERE m.campaign = ?
                UNION  -- the member's own row, even with no usable phone
                SELECT buyer_id, buyer_id
                FROM {{members}} WHERE campaign = ?
            ),
            window_orders AS (
                SELECT l.buyer_id, l.order_id, l.order_grand_total AS grand_total,
                       l.promocode,
                       l.line_amount AS line_revenue,
                       CASE WHEN os.purchased_price > 0
                            THEN os.purchased_price * l.quantity END AS line_cogs
                FROM {{lines}} l
                -- One cost row per SKU, as in the audience and in margin: a
                -- SKU on two offers repeated its lines and both their costs.
                LEFT JOIN (
                    SELECT sku, MAX(purchased_price) AS purchased_price
                    FROM {{stocks}}
                    WHERE sku IS NOT NULL
                    GROUP BY sku
                ) os ON os.sku = l.sku
                WHERE NOT l.is_return
                  AND l.is_active_source
                  -- From the moment the message went out, not from midnight
                  -- that day. Rounding the start down to a date credited
                  -- the campaign with every purchase made earlier the same
                  -- day — hours of ordinary trading, split at random
                  -- between the two arms, which on day one is the whole
                  -- reading. Both columns carry a timezone, so this
                  -- compares instants.
                  AND l.ordered_at >= ?
                  -- The parameter is cast explicitly because PostgreSQL cannot
                  -- infer its type from `? + INTERVAL` alone: it reads the sum
                  -- as an interval, which then refuses to compare against a
                  -- timestamp. DuckDB is happy either way, so the cast is the
                  -- portable spelling rather than a concession to one engine.
                  AND l.ordered_at < CAST(? AS TIMESTAMPTZ)
                                     + INTERVAL '{int(window_days)} days'
            ),
            alloc AS (
                SELECT buyer_id, order_id, promocode, line_cogs,
                       COALESCE(grand_total * line_revenue
                           / NULLIF(SUM(line_revenue) OVER (PARTITION BY order_id), 0),
                         0) AS revenue
                FROM window_orders
            ),
            per_buyer AS (
                SELECT buyer_id,
                       COUNT(DISTINCT order_id) AS orders,
                       SUM(revenue) AS revenue,
                       COALESCE(SUM(revenue - line_cogs)
                           FILTER (WHERE line_cogs IS NOT NULL), 0) AS margin,
                       COUNT(DISTINCT CASE WHEN promocode = ? THEN order_id END)
                           AS promo_orders
                FROM alloc
                GROUP BY buyer_id
            ),
            per_member AS (
                -- Roll every linked record up onto the roster member, so a
                -- person counts once however many customer rows they have.
                -- Orders belong to exactly one buyer row and roster phones
                -- are unique, so nothing is double counted here.
                SELECT l.member_id,
                       SUM(pb.orders) AS orders,
                       SUM(pb.revenue) AS revenue,
                       SUM(pb.margin) AS margin,
                       SUM(pb.promo_orders) AS promo_orders
                FROM linked l
                JOIN per_buyer pb ON pb.buyer_id = l.buyer_id
                GROUP BY l.member_id
            )
            -- Members the gateway never took are excluded from the arm
            -- itself. They could not respond to a message they never
            -- received, so counting them as contacts understates the rate
            -- on every reading. They stay visible as not_sent below.
            SELECT m.tier, m.assignment,
                   COUNT(*) FILTER (WHERE m.delivery_status IS DISTINCT FROM 'NotSent') AS contacts,
                   COUNT(pb.member_id) FILTER (WHERE m.delivery_status IS DISTINCT FROM 'NotSent') AS converted,
                   COALESCE(SUM(pb.orders) FILTER (WHERE m.delivery_status IS DISTINCT FROM 'NotSent'), 0) AS orders,
                   COALESCE(SUM(pb.revenue) FILTER (WHERE m.delivery_status IS DISTINCT FROM 'NotSent'), 0) AS revenue,
                   COALESCE(SUM(pb.margin) FILTER (WHERE m.delivery_status IS DISTINCT FROM 'NotSent'), 0) AS margin,
                   COALESCE(SUM(pb.promo_orders) FILTER (WHERE m.delivery_status IS DISTINCT FROM 'NotSent'), 0)
                       AS promo_orders,
                   COUNT(*) FILTER (WHERE m.delivered) AS delivered,
                   COUNT(*) FILTER (WHERE m.delivered = FALSE) AS undelivered,
                   -- Never handed to the gateway at all. Counted apart from
                   -- undelivered because it is a different failure: these
                   -- people were never treated, so leaving them in the
                   -- target arm dilutes whatever the message did.
                   COUNT(*) FILTER (WHERE m.delivery_status = 'NotSent')
                       AS not_sent
            FROM {{members}} m
            LEFT JOIN per_member pb ON pb.member_id = m.buyer_id
            WHERE m.campaign = ?
              -- The control arm was never sent to, so a delivery filter
              -- must not touch it, or the comparison loses its baseline.
              --
              -- IS NOT FALSE, not a bare truth test: delivered is NULL for
              -- everyone the gateway accepted but never reported on, and
              -- with the delivery webhook not reaching us those receipts
              -- never arrive. On the first campaign that was 246 people
              -- against 25 actual rejections — treating "in transit" as
              -- "undelivered" drops nine responders for every one refusal.
              {"AND (m.assignment = 'holdout' OR m.delivered IS NOT FALSE)"
               if delivered_only else ""}
            GROUP BY m.tier, m.assignment
            """,
            [campaign, campaign, sent_at, sent_at, promocode, campaign],
        )

        by_tier: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for (tier, assignment, contacts, converted, orders, revenue, margin,
             promo, delivered, undelivered, not_sent) in rows:
            by_tier.setdefault(tier, {})[assignment] = {
                "contacts": contacts,
                "converted": converted,
                "orders": orders,
                "revenue": float(revenue or 0),
                "margin": float(margin or 0),
                "promoOrders": promo,
                "delivered": delivered,
                "undelivered": undelivered,
                "notSent": not_sent,
            }

        empty = {"contacts": 0, "converted": 0, "orders": 0,
                 "revenue": 0.0, "margin": 0.0, "promoOrders": 0,
                 "delivered": 0, "undelivered": 0, "notSent": 0}

        def _blank() -> Dict[str, Any]:
            return dict(empty)

        tier_order = {SINGLE_GROUP_NAME: 0, "VIP": 0, "CORE": 1, "REACTIVATION": 2}
        segments = []
        overall_t, overall_h = _blank(), _blank()

        for tier in sorted(by_tier, key=lambda t: tier_order.get(t, 9)):
            t = by_tier[tier].get("target", _blank())
            h = by_tier[tier].get("holdout", _blank())
            for acc, src in ((overall_t, t), (overall_h, h)):
                for k in empty:
                    acc[k] += src[k]
            segments.append({
                "tier": tier,
                "target": t,
                "holdout": h,
                "comparison": _compare_groups(t, h),
            })

        return {
            "campaign": campaign,
            # A follow-up has no control of its own; its effect is read on the
            # campaign it follows, as two messages against none. And a campaign
            # that was followed up says so, because its lift then includes the
            # second message to some of its target arm.
            "followUpOf": follow_up_root(_load_json(criteria)),
            "followUps": await self._sms_follow_ups(campaign),
            "sentAt": sent_at.isoformat(),
            "windowDays": window_days,
            "deliveredOnly": delivered_only,
            "ltvBasis": ltv_basis,
            "holdoutPct": holdout_pct,
            "promocode": promocode,
            # What the send cost, so the one question the whole page exists to
            # answer — did this pay for itself — can be asked on the page rather
            # than against a provider invoice. None for campaigns sent before
            # the cost was recorded, and for those the page must not guess.
            "costTotal": float(cost_total) if cost_total is not None else None,
            "segments": segments,
            "overall": {
                "target": overall_t,
                "holdout": overall_h,
                "comparison": _compare_groups(overall_t, overall_h),
            },
        }

    async def _sms_follow_ups(self, campaign: str) -> List[Dict[str, Any]]:
        """The follow-ups frozen against ``campaign``, oldest first.

        Read through every campaign's criteria in Python rather than with a
        JSON operator: the two engines spell those differently, and the table
        holds dozens of rows, not thousands.
        """
        rows = await self._sms_run(
            """
            SELECT c.campaign, c.exported_at, c.sent_at, c.recipients_sent,
                   c.criteria,
                   COUNT(m.buyer_id) FILTER (WHERE m.assignment = 'target') AS target
            FROM {campaigns} c
            LEFT JOIN {members} m ON m.campaign = c.campaign
            GROUP BY c.campaign, c.exported_at, c.sent_at, c.recipients_sent,
                     c.criteria
            ORDER BY c.exported_at, c.campaign
            """
        )
        return [
            {
                "campaign": name,
                "sentAt": sent_at.isoformat() if sent_at else None,
                # What the gateway took once it has gone; the roster before.
                "recipients": recipients if recipients is not None else target,
            }
            for name, _exported, sent_at, recipients, criteria, target in rows
            if follow_up_root(_load_json(criteria)) == campaign
        ]

    async def backfill_sms_campaign_record(
        self,
        campaign: str,
        message_text: str,
        message_parts: int,
        recipients_sent: int,
        price_per_part: float,
        cost_total: float,
        notes: str,
    ) -> bool:
        """Fill in what a campaign sent, for one that predates the recording.

        Writes **only columns that are still NULL**, and returns False if the
        campaign already carries a record. The text of a sent campaign is
        evidence of what reached people's phones; a path that can overwrite it
        is a path by which every card stops being trustworthy.

        `notes` is where the provenance goes — restored by hand is not the same
        fact as recorded at send, and the page says which one it is looking at.
        """
        row = await self._sms_run("""
            UPDATE {campaigns}
            SET message_text = ?, message_parts = ?, recipients_sent = ?,
                price_per_part = ?, cost_total = ?, notes = ?
            WHERE campaign = ? AND message_text IS NULL
            RETURNING campaign
        """, [message_text, message_parts, recipients_sent, price_per_part,
              cost_total, notes, campaign], mode="one")
        return row is not None

    async def list_sms_campaigns(self) -> List[Dict[str, Any]]:
        """List frozen campaigns, newest export first.

        Carries what a campaign *was*, not only how big it was: the audience as
        it was frozen, the text as it went out, and what the gateway billed.
        All three were recorded from the start and none were readable anywhere
        — "which text went out in August, and to whom" had no answer short of a
        SQL prompt.
        """
        rows = await self._sms_run(
            """
            SELECT c.campaign, c.ltv_basis, c.sales_type, c.holdout_pct,
                   c.promocode, c.exported_at, c.sent_at, c.notes,
                   COUNT(m.buyer_id) AS members,
                   COUNT(m.buyer_id) FILTER (WHERE m.assignment = 'target') AS target,
                   COUNT(m.buyer_id) FILTER (WHERE m.assignment = 'holdout') AS holdout,
                   c.criteria, c.message_text, c.message_parts,
                   c.recipients_sent, c.price_per_part, c.cost_total,
                   COUNT(m.buyer_id) FILTER (WHERE m.delivered) AS delivered,
                   COUNT(m.buyer_id) FILTER (WHERE m.delivered IS FALSE)
                       AS undelivered
            FROM {campaigns} c
            LEFT JOIN {members} m ON m.campaign = c.campaign
            -- Spelled out rather than `GROUP BY ALL`, which only DuckDB has.
            GROUP BY c.campaign, c.ltv_basis, c.sales_type, c.holdout_pct,
                     c.promocode, c.exported_at, c.sent_at, c.notes,
                     c.criteria, c.message_text, c.message_parts,
                     c.recipients_sent, c.price_per_part, c.cost_total
            ORDER BY c.exported_at DESC
            """
        )

        return [
            {
                "campaign": r[0],
                "ltvBasis": r[1],
                "salesType": r[2],
                "holdoutPct": r[3],
                "promocode": r[4],
                "exportedAt": r[5].isoformat() if r[5] else None,
                "sentAt": r[6].isoformat() if r[6] else None,
                "notes": r[7],
                "members": r[8],
                "target": r[9],
                "holdout": r[10],
                # The audience as frozen. Stored as JSON because it snapshots a
                # form, not a schema; handed back as an object so the page can
                # say it in words.
                "criteria": _load_json(r[11]),
                # Named apart from the criteria it is read from, so the page
                # does not have to know where a follow-up keeps its root.
                "followUpOf": follow_up_root(_load_json(r[11])),
                "messageText": r[12],
                "messageParts": r[13],
                "recipientsSent": r[14],
                "pricePerPart": float(r[15]) if r[15] is not None else None,
                "costTotal": float(r[16]) if r[16] is not None else None,
                "delivered": r[17],
                "undelivered": r[18],
            }
            for r in rows
        ]

    async def get_sms_segments(
        self,
        max_recency_days: Optional[int] = None,
        vip_ltv: Optional[float] = None,
        core_ltv: Optional[float] = None,
        core_min_orders: int = 2,
        reactivation_max_recency: int = 120,
        sales_type: str = "retail",
        ltv_basis: str = "revenue",
        holdout_pct: int = 10,
        campaign: str = "default",
        tier: Optional[Union[str, Sequence[str]]] = None,
        filters: Optional["SmsAudienceFilters"] = None,
        grouping: str = "rfm",
        include_customers: bool = False,
        limit: int = 20000,
        groups: Optional[Sequence["SmsAudienceGroup"]] = None,
        exclusions: Optional[Sequence["SmsExclusionRule"]] = None,
    ) -> Dict[str, Any]:
        """
        Build RFM-based SMS campaign segments with a deterministic holdout group.

        Customers are scored on recency / frequency / lifetime value and assigned
        to exactly one tier (most valuable wins):

        * ``VIP``          - ltv >= vip_ltv. High baseline repeat rate; discounting
          them mostly cannibalises purchases that would have happened anyway.
        * ``CORE``         - orders >= core_min_orders OR ltv >= core_ltv.
        * ``REACTIVATION`` - single-order buyers still inside
          ``reactivation_max_recency`` days. Lowest baseline, highest headroom.

        Everyone outside ``max_recency_days``, without a usable phone number, or
        a single-order buyer past ``reactivation_max_recency`` is dropped.

        ``ltv_basis`` picks which lifetime value drives the tiering:

        * ``revenue`` - lifetime revenue.
        * ``margin``  - lifetime contribution margin (revenue minus COGS from
          ``offer_stocks.purchased_price``). Preferred when margin varies by
          brand, since revenue ranking otherwise steers budget towards
          low-margin customers.

        Both figures are always returned, so the two bases can be compared on
        the same people. Margin can be negative (goods sold below cost) and is
        deliberately not clipped. Where a SKU has no cost, that line is left out
        of the margin but still counted in revenue — ``costCoverage`` reports
        the costed share so under-scored customers are visible.

        ``holdout_pct`` of each tier is marked ``holdout`` instead of ``target``
        so campaign uplift can be measured. The split is a hash of
        (buyer_id, campaign): stable across reruns of the same campaign, and
        re-drawn when ``campaign`` changes so the same people are not always
        withheld.

        Args:
            max_recency_days: Drop customers whose last order is older than
                this (270 when unset). The window of a single-group audience;
                with ``groups`` it is each group's own, so pass neither this
                nor ``filters`` beside them.
            vip_ltv: VIP cut-off; defaults per basis (see SMS_TIER_DEFAULTS).
            core_ltv: CORE cut-off without repeat orders; defaults per basis.
            core_min_orders: Order count that qualifies for CORE.
            reactivation_max_recency: Recency cap for single-order buyers.
            sales_type: retail / b2b / all.
            ltv_basis: revenue or margin — which LTV drives tier assignment.
            holdout_pct: Percent of each tier withheld as control (0 disables).
            campaign: Campaign label; also seeds the holdout split.
            tier: Restrict the audience to these value levels (VIP / CORE /
                REACTIVATION). A filter on who is messaged, independent of how
                the result is measured — it applies under either grouping.
            filters: Extra audience predicates (recency, order count, LTV,
                average order, first purchase, city, brand, category, source,
                promocode, orders in a period). None or an empty set selects
                what the tier rules alone select.
            grouping: "rfm" for the three value tiers, "single" for one arm
                holding everyone the filters kept. A filtered audience usually
                wants "single": under "rfm" anyone outside all three tiers is
                dropped, which quietly removes most one-order buyers.
            include_customers: Include the customer rows, not just the summary.
            limit: Max customer rows returned when include_customers is set.
            groups: The audience as 1..MAX_AUDIENCE_GROUPS groups, a customer
                being in it if they match any of them. Each group has its own
                window and filters; everything else above applies to the
                union. Unset means one group of ``max_recency_days`` and
                ``filters``.
            exclusions: Up to MAX_EXCLUSION_RULES rules, each naming phone
                numbers that get no SMS (`SmsExclusionRule`). Applied to the
                numbers the one-SMS-per-phone rule left, so every other
                number keeps the record and the arm it has without them.
                With any, `totals`, `segments`, `customers` and each group's
                `recipients` are after them; the funnel gains `notExcluded`;
                `exclusions` says per rule how many numbers it names in the
                whole base (`matched`), how many of this audience it removes
                (`removed`, `removedTarget` of them in the target arm) and how
                many no other rule removes (`onlyHere`); and the criteria
                carry them as `exclude`, each with the dates it resolved to.
                Without any, the answer is the one before exclusions existed.

        Returns:
            Dict with per-tier summary, totals, the selection funnel (how many
            customers each rule left standing), each group's share of the
            audience and (optionally) customer rows.

        Raises:
            ValueError: If ltv_basis is not one of SMS_LTV_BASES, or groups
                are given beside ``max_recency_days`` or ``filters``.
            SmsExclusionRefused: An `sms` exclusion names a campaign that
                does not exist or has not been sent.
        """
        if ltv_basis not in SMS_LTV_BASES:
            raise ValueError(
                f"ltv_basis must be one of {', '.join(SMS_LTV_BASES)}, got {ltv_basis!r}"
            )
        if grouping not in SMS_GROUPINGS:
            raise ValueError(
                f"grouping must be one of {', '.join(SMS_GROUPINGS)}, got {grouping!r}"
            )
        if groups is None:
            groups = [SmsAudienceGroup(
                max_recency_days=(DEFAULT_WINDOW_DAYS if max_recency_days is None
                                  else max_recency_days),
                filters=filters or SmsAudienceFilters(),
            )]
        elif max_recency_days is not None or filters is not None:
            # Both would be a second definition of the first group, and
            # quietly preferring either is a campaign sent to an audience
            # nobody saw.
            raise ValueError("pass groups, or max_recency_days and filters — not both")
        groups = list(groups)

        defaults = SMS_TIER_DEFAULTS[ltv_basis]
        if vip_ltv is None:
            vip_ltv = defaults["vip"]
        if core_ltv is None:
            core_ltv = defaults["core"]

        # One tier or several: a discount aimed at Core and Reactivation but
        # not VIP is a single campaign with a single text, so the filter has to
        # take a set rather than forcing two rosters that must be reconciled.
        if isinstance(tier, str):
            tier = [tier]
        tiers = [t.upper() for t in tier] if tier else None
        # Kept under its own name: `tiers` is reused below for the per-arm sums.
        picked_levels = list(tiers or [])

        exclusions = list(exclusions or ())
        if len(exclusions) > MAX_EXCLUSION_RULES:
            raise ValueError(f"an audience holds at most {MAX_EXCLUSION_RULES} exclusions")
        # When each campaign an exclusion names went out — asked before the
        # audience, so a campaign never sent is refused, not matched by nobody.
        sent_at = await self._exclusion_campaigns(exclusions)
        # One day for the rules' dates and for the dates frozen with them.
        today = kyiv_today()

        # Postgres answers, and never by way of the store's own connection —
        # §34's invariant (the DuckDB branch went in step 14's S14-08).
        fragments, params, window = sms_segments_fragments(
            groups, order_lines=POSTGRES.order_lines, ltv_basis=ltv_basis,
            sales_type=sales_type, tiers=tiers, grouping=grouping,
            vip_ltv=vip_ltv, core_ltv=core_ltv, core_min_orders=core_min_orders,
            reactivation_max_recency=reactivation_max_recency,
            exclusions=exclusions, today=today,
        )

        from core.pg_sms_read import fetch_segments, render
        rows = await fetch_segments(render(**fragments), params)

        tiers: Dict[str, Dict[str, Any]] = {}
        customers = []
        funnel_counts = (0, 0, 0, 0, 0, 0, 0, 0)
        # Per group: how many customers its own conditions matched (the
        # funnel's `filtered` stage, one group at a time), how many of the
        # audience are in it, and how many are in it and in no other.
        n_groups = len(groups)
        matched = [0] * n_groups
        in_group = [0] * n_groups
        only_here = [0] * n_groups
        # Per exclusion: the numbers it names in the whole base, and of this
        # audience's numbers the ones it removes, those of them in the target
        # arm, and those no other exclusion removes.
        n_rules = len(exclusions)
        rule_matched = [0] * n_rules
        removed = [0] * n_rules
        removed_target = [0] * n_rules
        removed_alone = [0] * n_rules
        removed_numbers = 0
        for row in rows:
            (buyer_id, full_name, phone, city, row_tier, orders, ltv, aov,
             revenue_ltv, margin_ltv, margin_pct, cost_coverage,
             recency, last_order, first_order,
             last_order_id, last_order_total, last_order_item_count, last_order_items,
             f_customers, f_in_window, f_filtered, f_tiered, f_phone, f_subscribed,
             f_eligible, group_mask, f_reachable) = row[:_SEGMENT_FIXED_COLUMNS]
            funnel_counts = (f_customers, f_in_window, f_filtered, f_tiered,
                             f_phone, f_subscribed, f_reachable, f_eligible)
            # After the fixed projection: one count per group, then — only
            # with exclusions — the number's mask and one count per rule.
            tail = row[_SEGMENT_FIXED_COLUMNS:]
            matched = [int(v or 0) for v in tail[:n_groups]]
            excluded_mask = 0
            if n_rules:
                excluded_mask = int(tail[n_groups] or 0)
                rule_matched = [int(v or 0) for v in tail[n_groups + 1:n_groups + 1 + n_rules]]
            # The funnel row survives the RIGHT JOIN even when no customer does.
            if buyer_id is None:
                continue

            if excluded_mask:
                # A number an exclusion names: in neither arm, nor in any
                # figure below. The arm it would have had says how many
                # messages the exclusions take from the target.
                hits = [i for i in range(n_rules) if excluded_mask & (1 << i)]
                is_target = assign_arm(buyer_id, campaign, holdout_pct) == "target"
                for i in hits:
                    removed[i] += 1
                    if is_target:
                        removed_target[i] += 1
                if len(hits) == 1:
                    removed_alone[hits[0]] += 1
                removed_numbers += 1
                continue

            # The mask is the phone's: every group that reaches this number
            # through any of the buyers sharing it, not only the buyer the
            # number went to. So a group's count is the phones it would reach
            # alone, and `onlyHere` the ones no other group reaches at all.
            mask = int(group_mask or 0)
            members = [i for i in range(len(groups)) if mask & (1 << i)]
            for i in members:
                in_group[i] += 1
            if len(members) == 1:
                only_here[members[0]] += 1

            assignment = assign_arm(buyer_id, campaign, holdout_pct)

            stats = tiers.setdefault(row_tier, {
                "tier": row_tier, "total": 0, "target": 0, "holdout": 0,
                "ltv": 0.0, "revenue": 0.0, "margin": 0.0,
                "_recency_sum": 0, "_orders_sum": 0,
            })
            stats["total"] += 1
            stats[assignment] += 1
            stats["ltv"] += float(ltv or 0)
            stats["revenue"] += float(revenue_ltv or 0)
            stats["margin"] += float(margin_ltv or 0)
            stats["_recency_sum"] += recency
            stats["_orders_sum"] += orders

            if include_customers and len(customers) < limit:
                customers.append({
                    "buyerId": buyer_id,
                    "fullName": full_name,
                    "phone": phone,
                    "city": city,
                    "tier": row_tier,
                    "orders": orders,
                    "ltv": float(ltv or 0),
                    "avgOrderValue": float(aov or 0),
                    "revenueLtv": float(revenue_ltv or 0),
                    "marginLtv": float(margin_ltv or 0),
                    "marginPct": float(margin_pct) if margin_pct is not None else None,
                    "costCoverage": float(cost_coverage or 0),
                    "recencyDays": recency,
                    "lastOrderDate": last_order.isoformat() if last_order else None,
                    "firstOrderDate": first_order.isoformat() if first_order else None,
                    "lastOrderId": last_order_id,
                    "lastOrderTotal": float(last_order_total or 0),
                    "lastOrderItemCount": last_order_item_count or 0,
                    "lastOrderItems": last_order_items,
                    "assignment": assignment,
                })

        tier_order = {SINGLE_GROUP_NAME: 0, "VIP": 0, "CORE": 1, "REACTIVATION": 2}
        summary = []
        for stats in sorted(tiers.values(), key=lambda s: tier_order.get(s["tier"], 9)):
            total = stats["total"]
            summary.append({
                "tier": stats["tier"],
                "total": total,
                "target": stats["target"],
                "holdout": stats["holdout"],
                "totalLtv": round(stats["ltv"], 2),
                "avgLtv": round(stats["ltv"] / total, 2) if total else 0,
                "totalRevenue": round(stats["revenue"], 2),
                "totalMargin": round(stats["margin"], 2),
                "marginPct": round(100.0 * stats["margin"] / stats["revenue"], 1)
                             if stats["revenue"] else None,
                "avgOrders": round(stats["_orders_sum"] / total, 2) if total else 0,
                "avgRecencyDays": round(stats["_recency_sum"] / total) if total else 0,
            })

        total_customers = sum(s["total"] for s in summary)
        (f_customers, f_in_window, f_filtered, f_tiered, f_phone, f_subscribed,
         f_reachable, f_eligible) = funnel_counts
        result: Dict[str, Any] = {
            "campaign": campaign,
            "salesType": sales_type,
            "ltvBasis": ltv_basis,
            "grouping": grouping,
            "criteria": {
                # The base window everyone is read in: the widest group's.
                # With one group it is that group's window, as it always was.
                "maxRecencyDays": window,
                "ltvBasis": ltv_basis,
                "vipLtv": vip_ltv,
                "coreLtv": core_ltv,
                "coreMinOrders": core_min_orders,
                "reactivationMaxRecency": reactivation_max_recency,
                "holdoutPct": holdout_pct,
                "grouping": grouping,
                # Frozen with the campaign. Without it a filtered roster is a
                # list of phone numbers nobody can explain a month later.
                # `filters` is the first group's, for readers from before
                # groups; `groups` is the whole audience.
                "filters": groups[0].filters.as_dict(),
                "groups": [g.as_dict() for g in groups],
                # The value level, which narrows the audience like a filter.
                # Not frozen before 2026-10-17, so a VIP-only campaign read
                # back as "everyone" — in its own description and when the
                # next campaign was built "like that one". Empty is every level.
                "tiers": picked_levels,
            },
            # Each group's share of the audience, counted in phones, because a
            # phone is what receives the SMS. `recipients` is the audience's
            # numbers this group reaches — what the group would send to on its
            # own — so the figures overlap and add up to more than the total
            # when a number is in two groups; `onlyHere` is the part no other
            # group reaches. `matched` is the group's own conditions before the
            # common rules — phone, opt-out, level, one SMS per phone — so a
            # group that empties the audience can be told from one whose people
            # simply cannot be messaged.
            "groups": [
                {"group": n, "matched": matched[n - 1],
                 "recipients": in_group[n - 1], "onlyHere": only_here[n - 1]}
                for n in range(1, len(groups) + 1)
            ],
            # How the base narrowed, rule by rule, in the order the query
            # applies them. Published because the tier sizes on their own look
            # arbitrary: the drop from every customer to a sendable list is
            # most of the story, and it is invisible in the segment totals.
            "funnel": [
                {"stage": "customers", "remaining": int(f_customers or 0)},
                {"stage": "inWindow", "remaining": int(f_in_window or 0)},
                {"stage": "filtered", "remaining": int(f_filtered or 0)},
                {"stage": "tiered", "remaining": int(f_tiered or 0)},
                {"stage": "phone", "remaining": int(f_phone or 0)},
                {"stage": "subscribed", "remaining": int(f_subscribed or 0)},
                # Numbers the gateway rejected in two campaigns
                # (`sql_dialect.SMS_REJECTED_STATUSES`): shown as their own
                # stage, never folded into the opt-outs above.
                {"stage": "reachable", "remaining": int(f_reachable or 0)},
                {"stage": "uniquePhone", "remaining": int(f_eligible or 0)},
            ],
            "segments": summary,
            "totals": {
                "customers": total_customers,
                "target": sum(s["target"] for s in summary),
                "holdout": sum(s["holdout"] for s in summary),
            },
            "customers": customers if include_customers else [],
            "truncated": include_customers and total_customers > limit,
        }
        if not exclusions:
            return result

        # The stage after `uniquePhone`: its numbers less the ones the
        # exclusions take out of this audience. Without a level subset that
        # is every unique number no rule names; with one (`tier`), which the
        # funnel has never applied, its drop is still exactly what the
        # exclusions remove from the campaign.
        result["funnel"].append({
            "stage": "notExcluded",
            "remaining": int(f_eligible or 0) - removed_numbers,
        })
        # Counted in numbers, as the groups are. `removed` overlap when a
        # number is named by two rules; `onlyHere` is the part no other rule
        # removes.
        result["exclusions"] = [
            {"rule": n, "matched": rule_matched[n - 1], "removed": removed[n - 1],
             "removedTarget": removed_target[n - 1], "onlyHere": removed_alone[n - 1]}
            for n in range(1, n_rules + 1)
        ]
        # Frozen with the campaign, each with the dates it resolved to today.
        result["criteria"]["exclude"] = [
            rule.as_dict(today, sent_at.get(rule.campaign) if rule.campaign else None)
            for rule in exclusions
        ]
        return result

    async def _exclusion_campaigns(
        self, exclusions: Sequence["SmsExclusionRule"],
    ) -> Dict[str, Any]:
        """When each campaign an `sms` exclusion names was sent.

        Raises `SmsExclusionRefused` naming the first rule whose campaign does
        not exist or has no `sent_at`: matched as it stands such a rule would
        name nobody, and a rule that silently removes no one reads, to whoever
        set it, as a rule that worked.
        """
        names = sorted({r.campaign for r in exclusions if r.campaign is not None})
        if not names:
            return {}
        rows = await self._sms_run(
            "SELECT campaign, sent_at FROM {campaigns} WHERE campaign IN ("
            + ", ".join("?" * len(names)) + ")",
            names,
        ) or []
        sent = {name: when for name, when in rows if when is not None}
        for n, rule in enumerate(exclusions, start=1):
            if rule.campaign is not None and rule.campaign not in sent:
                raise SmsExclusionRefused(
                    f"exclude[{n}]: campaign {rule.campaign!r} has not been sent")
        return sent
