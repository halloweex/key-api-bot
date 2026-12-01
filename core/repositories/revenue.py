"""DuckDBStore revenue and analytics methods."""
from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Optional, List, Dict, Any, Tuple

from core.duckdb_constants import OFFLINE_STORE_SOURCE_ID, UNKNOWN_BRAND, brand_where
from core.filters import by_month
from core.models import OrderStatus
from core.repositories.customers import _INSIGHTS_PERIOD_SQL, insights_filter_scope
from core.sql_dialect import DOUGHNUT_SOURCE_IDS, TODAY_IN_KYIV
from core import read_fallback

logger = logging.getLogger(__name__)


# The category tree. Every tab's category filter resolves it through the
# filter bar's router (`_category_ids`), so the text lives here rather than in
# any one of them.
_CATEGORY_TREE_SQL = """
    WITH RECURSIVE category_tree AS (
        SELECT id FROM {categories} WHERE id = ?
        UNION ALL
        SELECT c.id FROM {categories} c
        JOIN category_tree ct ON c.parent_id = ct.id
    )
    SELECT id FROM category_tree
    -- Ordered because the result becomes an `IN (...)` list that is compared
    -- between engines; unordered, the two would build the same filter from a
    -- different list and a differential test would report a difference that
    -- is not one.
    ORDER BY id
"""


# ─── The filter bar's four dropdowns ────────────────────────────────────────
#
# Not a tab: the header, drawn on every page but `/traffic`. One body each,
# two engines, and the table names are the only thing that differs — every
# hole below already existed on `Dialect`, so this port needed no change to
# it. Why they share one flag, and why their `ORDER BY` is portable, is in
# `core/pg_lookups_read.py`.

_ROOT_CATEGORIES_SQL = """
    SELECT id, name FROM {categories}
    WHERE parent_id IS NULL
    ORDER BY name
"""

_CHILD_CATEGORIES_SQL = """
    SELECT id, name FROM {categories}
    WHERE parent_id = ?
    ORDER BY name
"""

_BRANDS_SQL = """
    SELECT DISTINCT brand FROM {products}
    WHERE brand IS NOT NULL AND brand != ''
    ORDER BY brand
"""

# Deliberately a second statement rather than a `UNION` onto the list above:
# the unknown bucket is a different question (does one exist?) with a
# different answer type, and folding it in would put its placement in the
# dropdown at the mercy of the sort. `BrandFilter` sorts by label anyway.
_UNBRANDED_EXISTS_SQL = """
    SELECT EXISTS (
        SELECT 1 FROM {products} WHERE brand IS NULL OR TRIM(brand) = ''
    )
"""

_PROMOCODES_SQL = """
    SELECT DISTINCT promocode FROM {silver_orders}
    WHERE promocode IS NOT NULL AND promocode != ''
    ORDER BY promocode
"""


# ─── What `/dashboard` reads besides Gold ───────────────────────────────────
#
# One body each, rendered for Postgres (`_dashboard_run`). `{where}` and
# `{ids}` are predicates the caller builds from validated parts and never
# from user text; everything else is a table name on `Dialect`.

_RETURN_ORDERS_SQL = """
    SELECT
        s.id,
        s.order_date,
        s.grand_total,
        s.status_id,
        s.source_name,
        s.buyer_id,
        b.full_name AS buyer_name,
        b.phone AS buyer_phone,
        s.manager_id,
        m.name AS manager_name
    FROM {silver_orders} s
    LEFT JOIN {buyers} b ON s.buyer_id = b.id
    LEFT JOIN {managers} m ON s.manager_id = m.id
    WHERE {where}
    -- `s.id` breaks the tie under the LIMIT. Two orders on one day is the
    -- ordinary case, and without it the two engines would keep different rows.
    ORDER BY s.order_date DESC, s.id DESC
    LIMIT ?
"""

# The doughnut, filtered. The line level rather than Gold, because a category
# or brand filter is a fact about a *line* and Gold has already folded them
# away — and `COUNT(DISTINCT order_id)` rather than `COUNT(*)`, because one
# order matching on three lines is still one order.
_SALES_BY_SOURCE_FILTERED_SQL = """
    SELECT l.source_id,
           COUNT(DISTINCT l.order_id) as orders,
           COALESCE(SUM(l.line_amount), 0) as revenue
    FROM {order_lines} l
    WHERE {where}
    GROUP BY l.source_id
    ORDER BY revenue DESC, l.source_id
"""

# The doughnut under a promocode alone: whole orders and the money they brought
# in, as the trend and the cards read the same filter.
_SALES_BY_SOURCE_ORDERS_SQL = """
    SELECT s.source_id,
           COUNT(DISTINCT s.id) as orders,
           COALESCE(SUM(s.grand_total), 0) as revenue
    FROM {silver_orders} s
    WHERE {where}
    GROUP BY s.source_id
    ORDER BY revenue DESC, s.source_id
"""

# The doughnut, unfiltered. `{channel_measures}` is the one hole here that is
# not a name: DuckDB's Gold spells a channel as a column and Postgres' as a
# dimension, and `core.sql_dialect` renders that from one home.
_SALES_BY_SOURCE_GOLD_SQL = """
    SELECT
        {channel_measures}
    FROM {gold_daily_revenue}
    WHERE {where}
"""

# ─── The three that used to read `gold_daily_products` ──────────────────────
#
# That table exists only in DuckDB, and deriving it in Postgres is the wrong
# size — the same conclusion `/inventory`, `/marketing`, `/reports` and
# `/products_intel` each reached. The line level already carries what these
# ask for, and Gold's own predicate (`NOT is_return AND is_active_source`) is
# re-applied here because that is what Gold applied when it materialised those
# rows.
#
# Measured on the production backup over a closed 30-day window, per brand:
# **quantity 0 differing, revenue 0 differing** across all 32. The line level
# reproduces Gold exactly on everything these read — except the two things
# below, which it corrects.
#
# ONE: the product list was fragmented, and this is the bigger of the two.
#
# `gold_daily_products` stores the name *as sold*, and the shop renames
# products — a Ukrainian description one month, the Latin brand name the next.
# 193 of 268 products carry more than one name over thirty days, and all 193
# have exactly one name in the catalogue. `get_product_performance` grouped by
# that name, so it split those products into two rows or more each, understated
# every one of them and mis-ranked the chart: its top row showed ₴103,000.26
# for a product that made ₴145,452.36. Grouping by `product_id` is what
# `get_top_products` and both promocode paths already did.
#
# The name shown is therefore the catalogue's, falling back to the sold one for
# the 8.2 % of lines that carry no `product_id`. `MIN`, never `ANY_VALUE`: the
# latter is free to pick a different row in each engine, which is a
# differential test that flakes rather than a fact.
#
# TWO: the brand card's order count was inflated by a third.
#
# Gold stores `COUNT(DISTINCT order_id)` per (date, sales_type, source_id,
# product) cell, so summing the cells of a brand counts one order once per
# product it contained. Measured over the same window: **3,858 against a true
# 2,853, a 35.2 % overstatement**, wrong on 22 of 32 brands — NEOGEN showed
# 1,109 orders against 680. `COUNT(DISTINCT order_id)` is the answer that was
# wanted, and porting the inflation so two engines agree on a wrong number is
# the worst outcome available.

_TOP_PRODUCTS_SQL = """
    SELECT
        COALESCE(MIN(l.catalog_product_name), MIN(l.product_name)) AS product_name,
        SUM(l.quantity) AS total_qty
    FROM {order_lines} l
    WHERE {where}
    GROUP BY COALESCE(CAST(l.product_id AS VARCHAR), l.product_name)
    ORDER BY total_qty DESC, product_name
    LIMIT ?
"""

_TOP_PRODUCTS_BY_REVENUE_SQL = """
    SELECT
        COALESCE(MIN(l.catalog_product_name), MIN(l.product_name)) AS product_name,
        SUM(l.line_amount) AS revenue,
        SUM(l.quantity) AS quantity
    FROM {order_lines} l
    WHERE {where}
    GROUP BY COALESCE(CAST(l.product_id AS VARCHAR), l.product_name)
    ORDER BY revenue DESC, product_name
    LIMIT 10
"""

_CATEGORY_BREAKDOWN_SQL = """
    SELECT
        COALESCE(l.parent_category_name, l.category_name, 'Other') AS category_name,
        SUM(l.line_amount) AS revenue,
        SUM(l.quantity) AS quantity
    FROM {order_lines} l
    WHERE {where}
    GROUP BY COALESCE(l.parent_category_name, l.category_name, 'Other')
    ORDER BY revenue DESC, category_name
"""

_BRAND_ANALYTICS_SQL = """
    SELECT
        COALESCE(l.brand, 'Unknown') AS brand_name,
        SUM(l.line_amount) AS revenue,
        SUM(l.quantity) AS quantity,
        COUNT(DISTINCT l.order_id) AS orders
    FROM {order_lines} l
    WHERE {where}
    GROUP BY COALESCE(l.brand, 'Unknown')
    ORDER BY revenue DESC, brand_name
"""


_SUBCATEGORY_SQL = """
    SELECT
        l.category_name as subcategory_name,
        SUM(l.line_amount) as revenue,
        SUM(l.quantity) as quantity
    FROM {order_lines} l
    WHERE {where}
        AND (l.parent_category_name = ?
             OR (l.category_name = ? AND l.parent_category_id IS NULL))
        {brand_filter}
        {promocode_filter}
    GROUP BY l.category_name
    ORDER BY revenue DESC, l.category_name
"""


# ─── The managers screen ────────────────────────────────────────────────────
#
# What each manager sold in a year, split by the `sales_type` Silver gave it —
# the one screen an admin classifies managers from. It reads Postgres's Silver
# and nothing else (`get_manager_sales_365d`); a failure is refused naming
# `managers`.
#
# The window starts from Kyiv's day, not from `CURRENT_DATE`. That is the
# server's day, UTC on the Postgres server — so between 21:00 and midnight UTC
# a read would reach one day further back than the dashboard means.
# `order_date` is already the Kyiv date in Silver, so once today is too, the
# window is one calendar.
#
# The `ORDER BY` is not cosmetic. The route joins a manager's sales types in
# descending revenue and keeps the arrival order on a tie; without it that
# order is whatever the hash aggregate produced, and the label on the screen
# could change from one read to the next.
_MANAGER_SALES_365D_SQL = """
    SELECT manager_id, sales_type, COALESCE(SUM(grand_total), 0) AS revenue
    FROM {silver_orders}
    WHERE NOT is_return AND is_active_source
      AND order_date >= """ + TODAY_IN_KYIV + """ - INTERVAL '365 days'
    GROUP BY manager_id, sales_type
    ORDER BY manager_id NULLS FIRST, sales_type
"""


# `/api/summary` for a source the dashboard does not ask Gold about — 3
# (Opencart) or 5 (Виставка), with no category, brand or promocode — answers
# four zeros, as it has since the summary first read Gold: DuckDB's Gold had
# no column for either, and its routing answered zeros without a row read.
# Kept as a constant by the owner's decision 5 for step 14 (2026-10-21), even
# though the trend shows source 5's money: correcting it is a change of its
# own, to be made once the answer from Gold's `source_id` dimension is ready,
# and never inside a change whose claim is that no number moved.
# `tests/unit/test_step12_odna_bronza.py`
# (`test_a_source_gold_is_not_asked_about_never_reaches_it`) pins it.
_NO_GOLD_SOURCE_TOTALS: Tuple[int, int, int, int] = (0, 0, 0, 0)


# The sources `/reports` lists a row for, and the names it lists them under
# (the CSV prints them as they stand). The three online channels it has always
# listed, and the offline store since the owner's decision of 2026-11-15 — a
# source the report did not list would answer `source_id=7` with an empty
# table and zero totals. The exhibition (5) is still left out, by decision 5.
# Said in Ukrainian like Silver's `source_name` for it; the page shows its own
# words for the offline store (`SourceTable`).
_REPORT_SOURCE_NAMES: Dict[int, str] = {
    1: "Instagram", 2: "Telegram", 4: "Shopify",
    OFFLINE_STORE_SOURCE_ID: "Офлайн-магазин",
}


def _at_least_the_root(category_id: int, found: List[int]) -> List[int]:
    """Never hand back an empty list, because the caller builds `IN (...)`.

    The anchor of the recursive term is `WHERE id = ?`, so an existing
    category always yields itself and this changes nothing. A category id that
    is *not* in the table yields nothing at all, and the seven callers then
    render `category_id IN ()` — a parser error on both engines, so
    `?category_id=99999` was a 500 rather than an empty report.

    Older than this port: `_get_category_with_children` used to open with
    `result = [category_id]` and then never use it, which reads as dead code
    and is really a guard somebody wrote and then wired up wrong. Found by the
    routing test, whose fixture database has no categories in it at all.

    Returning the root keeps the filter valid and means the right thing: no
    product carries a category that does not exist, so the report is empty.
    """
    return found or [category_id]


# The monthly report's eleven figures when a brand or category is chosen.
#
# Gold carries no product dimension, so this reads the order lines.
#
# Customers are people over the whole window: whoever bought a matching line,
# once, however many days they came back — the unfiltered report's count
# (`_INSIGHTS_PERIOD_SQL`, the dashboard's) narrowed to the lines. Until
# 2026-11-11 both paths summed a distinct count per (date, sales_type) cell,
# Gold's grain, so "customers" meant buyer-days: within a few of the orders on
# a month (October 2026, retail: 1 295 against 1 299 orders and 1 231 people)
# and 42 880 against 19 425 people over the whole history. The owner chose
# people. Orders, revenue and the channels read the same either way: an order
# has one date and one sales type.
#
# Revenue is the matching lines' `line_amount`, not the orders' grand totals —
# a brand's sales, not the value of every basket it appeared in. That is what
# `/api/summary` has always shown under the same filter.
#
# The column order is `_MONTH_SQL`'s, which `_fetch_month` unpacks.
_MARKETING_LINES_PERIOD_SQL = """
    SELECT
        COALESCE(SUM(l.line_amount), 0),
        COUNT(DISTINCT l.order_id),
        COUNT(DISTINCT l.buyer_id),
        COUNT(DISTINCT CASE WHEN l.is_new_customer THEN l.buyer_id END),
        COUNT(DISTINCT CASE WHEN NOT l.is_new_customer THEN l.buyer_id END),
        COALESCE(SUM(CASE WHEN l.source_id = 1 THEN l.line_amount END), 0),
        COALESCE(SUM(CASE WHEN l.source_id = 2 THEN l.line_amount END), 0),
        COALESCE(SUM(CASE WHEN l.source_id = 4 THEN l.line_amount END), 0),
        COUNT(DISTINCT CASE WHEN l.source_id = 1 THEN l.order_id END),
        COUNT(DISTINCT CASE WHEN l.source_id = 2 THEN l.order_id END),
        COUNT(DISTINCT CASE WHEN l.source_id = 4 THEN l.order_id END)
    FROM {order_lines} l
    WHERE NOT l.is_return
      AND l.is_active_source
      AND l.order_date BETWEEN ? AND ?
      AND {where}
"""


# ─── The trend's sold days, split into returning and new customers ──────────
#
# The chart's toggle «Постоянные и новые» (the owner's request, 2026-12-01):
# each sold day's money in two parts that add up to the trend's bar.
#
# Returning is a buyer who had bought before: Silver's first purchase
# (`silver_recompute_ctes`) puts `is_new_customer` on an earning order placed
# on its buyer's first day, on any source and of any sales type, so a buyer
# whose first order was on another source or of another sales type is
# returning here — Gold's `returning_customers`, counted in money. New is every
# other earning row: a first day's orders, and an order with no buyer, whom
# nobody can call returning.
#
# One predicate and its complement, so the two sums are the slice's money
# split and never more or less: an `is_new_customer` that were NULL would land
# in "new", not in neither.
#
# `{rel}`, `{amt}` and `{where}` are the slice the header's filters select
# (`insights_filter_scope`): the order lines and their value under a brand or
# a category, the orders and their `grand_total` otherwise. That is the
# trend's own choice of measure (`get_revenue_trend`), and Gold's revenue is
# `grand_total` over the same earning rows, so on every date the two parts
# add up to the trend's revenue under every filter. `{order_lines}` and
# `{silver_orders}` inside `{rel}` are rendered by the runner.
_RETURNING_ROW = "x.buyer_id IS NOT NULL AND NOT x.is_new_customer"

_CUSTOMER_SPLIT_MEASURES = (
    "COALESCE(SUM(CASE WHEN " + _RETURNING_ROW + " THEN {amt} ELSE 0 END), 0),\n"
    "           COALESCE(SUM(CASE WHEN " + _RETURNING_ROW + " THEN 0 ELSE {amt} END), 0)"
)

_CUSTOMER_SPLIT_DAILY_SQL = """
    SELECT x.order_date,
           """ + _CUSTOMER_SPLIT_MEASURES + """
    FROM {rel}
    WHERE {where}
    GROUP BY x.order_date
    ORDER BY x.order_date
"""

# The same dates a year earlier, for the share beside the chip: one row.
_CUSTOMER_SPLIT_TOTALS_SQL = """
    SELECT """ + _CUSTOMER_SPLIT_MEASURES + """
    FROM {rel}
    WHERE {where}
"""


def _returning_share(returning: float, new: float) -> Optional[float]:
    """Returning's part of the money, 0..1 to four places; None with no money
    to divide."""
    total = returning + new
    return round(returning / total, 4) if total > 0 else None


class RevenueMixin:

    # ── What answers `/reports`, `/marketing`, the filter bar and `/dashboard`
    #
    # Postgres, and nothing else: `_reports_run`, `_marketing_run` and
    # `_lookups_run` since step 14's S14-05, and since S14-06 the dashboard's
    # four — `_dashboard_run`, `_pg_gold_summary`, `_pg_gold_series` and
    # `_pg_silver` — with `get_manager_sales_365d`. Each runs its statement
    # there and, on any failure, raises `read_fallback.refuse(<surface>, exc)`
    # — the 503 naming the surface that `fall_back` gave under
    # `KS_READ_FALLBACK=off`, production's mode since 2026-10-09. Their
    # `KS_READ_*` switches are no longer read, and without `KS_PG_DSN` the pool
    # raises and that is the refusal. None of them takes the DuckDB store
    # lock, and nothing in this mixin reaches DuckDB any more.

    async def _reports_run(
        self, sql: str, params: Optional[List[Any]] = None,
    ) -> List[Tuple]:
        """Run one report query against Postgres; a failure is a refusal
        naming `reports`."""
        from core.sql_dialect import POSTGRES

        from core import pg_reports_read

        params = list(params or [])
        try:
            return await pg_reports_read.fetch(
                self._render_report(sql, POSTGRES), params)
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("reports", exc)

    @staticmethod
    def _render_report(sql: str, dialect, **extra) -> str:
        """The holes the report and marketing bodies use.

        All the table names already existed on `Dialect`, which is why the
        `/reports` port needed no change to it. `period_measures` is the one
        that is not a name: the two Golds differ in *shape* there, and
        `core.sql_dialect.marketing_period_measures` renders that difference
        from one place.
        """
        from core.sql_dialect import render_tables

        return render_tables(sql, dialect, **extra)

    async def _marketing_run(
        self, sql: str, params: Optional[List[Any]] = None, **extra,
    ) -> List[Tuple]:
        """`_reports_run`'s twin for `/marketing`: Postgres, and a failure is
        a refusal naming `marketing`.

        `/marketing` reads Gold and the goals as well as Silver. The goals
        (`{revenue_goals}`, chain 7a's table) used to take a branch of their
        own here, to Postgres with no fallback while the chain wrote there;
        with every read in Postgres that branch is this one. A failed goal
        read is now counted and refused like the rest of the page, where it
        used to escape uncounted.
        """
        from core.sql_dialect import POSTGRES

        from core import pg_marketing_read

        params = list(params or [])
        try:
            return await pg_marketing_read.fetch(
                self._render_report(sql, POSTGRES, **extra), params)
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("marketing", exc)

    async def _dashboard_run(
        self, sql: str, params: Optional[List[Any]] = None,
    ) -> List[Tuple]:
        """`_reports_run`'s twin for what `/dashboard` reads besides Gold:
        Postgres, and a failure is a refusal naming `dashboard`.

        One path since step 14's S14-06. `KS_READ_DASHBOARD` is not read. A
        statement reading `{managers}` (the returns list) used to take a
        branch of its own here, to Postgres with no fallback while chain 5
        wrote there (`pg_managers_write.reads_the_chain`); with every read in
        Postgres that branch is this one, and a failed join is now counted and
        refused like the rest of the page, where it used to escape uncounted.
        """
        from core.sql_dialect import POSTGRES

        from core import pg_dashboard_read

        params = list(params or [])
        try:
            return await pg_dashboard_read.fetch(
                self._render_report(sql, POSTGRES), params)
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("dashboard", exc)

    async def _lookups_run(
        self, sql: str, params: Optional[List[Any]] = None,
    ) -> List[Tuple]:
        """`_reports_run`'s twin for the filter bar: Postgres, and a failure
        is a refusal naming `lookups`.

        Refused like the tab it sits on (DN-20b): `/api/categories`,
        `/api/brands`, `/api/promocodes` and the category children answer 503
        naming `lookups`, on every tab at once — as they have under
        `KS_READ_FALLBACK=off` since 2026-10-09. A filter bar drawn from a
        DuckDB nothing writes any more would offer categories and brands the
        page's own numbers no longer know.
        `tests/unit/test_read_fallback_http.py` pins it.
        """
        from core.sql_dialect import POSTGRES

        from core import pg_lookups_read

        params = list(params or [])
        try:
            return await pg_lookups_read.fetch(
                self._render_report(sql, POSTGRES), params)
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("lookups", exc)

    async def _category_ids(self, category_id: int) -> List[int]:
        """A category and its descendants, from Postgres.

        ON THE FILTER BAR'S ROUTER RATHER THAN THE CALLING TAB'S

        It rode `/reports`' router while that was its only caller, and that
        stopped being right the moment a second tab used it. The tree is
        filter chrome — the same thing the four header dropdowns are, shared
        by every tab's callers and belonging to none of them — so it runs on
        `_lookups_run`, and a failure is refused naming `lookups`.

        It takes no connection and no store lock, so a caller may ask it from
        anywhere — the older `_get_category_with_children`, which ran the same
        text on a DuckDB connection its caller held, went with the DuckDB
        tails it served (step 14, S14-05).
        """
        rows = await self._lookups_run(_CATEGORY_TREE_SQL, [category_id])
        return _at_least_the_root(category_id, [row[0] for row in rows])

    # ── The Gold primitives: `/api/summary`'s totals, the trend's series ────
    #
    # Postgres's `gold.daily_revenue`, one path since step 14's S14-06: a
    # failure is a refusal naming `dashboard`, and `KS_READ_GOLD` is not read.
    # Which requests reach Gold at all is the callers' routing, unchanged from
    # when DuckDB's Gold decided it: no line-level filter, no promocode, and
    # no source outside `_GOLD_SOURCE_IDS`.

    async def _pg_gold_summary(
        self,
        start_date: date,
        end_date: date,
        sales_type: str,
        source_id: Optional[int],
    ) -> Tuple[int, float, int, float]:
        """`(orders, revenue, returns, returns_revenue)` from Gold."""
        from core import pg_gold_read

        try:
            return await pg_gold_read.fetch_summary(
                start_date, end_date, sales_type, source_id)
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("dashboard", exc)

    @staticmethod
    def _comparison_window(
        start_date: date, end_date: date, compare_type: str,
    ) -> Tuple[date, date]:
        """The comparison period's bounds — one home for the trend, the
        organic traffic block and the marketing report."""
        if compare_type == "year_ago":
            from dateutil.relativedelta import relativedelta
            return start_date - relativedelta(years=1), end_date - relativedelta(years=1)
        if compare_type == "month_ago":
            from dateutil.relativedelta import relativedelta
            return start_date - relativedelta(months=1), end_date - relativedelta(months=1)
        period_days = (end_date - start_date).days + 1
        prev_end = start_date - timedelta(days=1)
        return prev_end - timedelta(days=period_days - 1), prev_end

    async def _pg_gold_series(
        self,
        start_date: date,
        end_date: date,
        sales_type: str,
        source_id: Optional[int],
    ) -> List[Tuple[date, float, int]]:
        """`(day, revenue, order_count)` rows from Gold, days with no row
        absent — the caller fills the calendar."""
        from core import pg_gold_read

        try:
            return await pg_gold_read.fetch_series(
                start_date, end_date, sales_type, source_id)
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("dashboard", exc)

    async def get_summary_stats(
        self,
        start_date: date,
        end_date: date,
        source_id: Optional[int] = None,
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
        sales_type: str = "retail",
        promocode: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Summary statistics for a date range, from Postgres's Gold or Silver.

        A category, brand or promocode reads the order lines (Silver), since
        Gold has folded them away; anything else reads Gold — except a source
        Gold is not asked about (`_GOLD_SOURCE_IDS`), which answers zeros
        (`_NO_GOLD_SOURCE_TOTALS`, the owner's decision 5). None of it takes
        the DuckDB store lock (step 14, S14-06).
        """
        if category_id or brand:
            # The line level keeps distinct order counts correct: it holds the
            # order id beside every line. The category tree is the filter
            # bar's (`_category_ids`), resolved first, as it always was.
            cat_ids = (await self._category_ids(category_id)
                       if category_id else None)
            lines_sql, lines_params, ret_sql, ret_params = (
                self._build_silver_filtered_summary_queries(
                    start_date, end_date, sales_type, source_id,
                    cat_ids, brand, promocode,
                ))
            lines = await self._pg_silver(lines_sql, lines_params)
            returns = await self._pg_silver(ret_sql, ret_params)
            totals: Tuple[Any, Any, Any, Any] = (
                lines[0][0], lines[0][1], returns[0][0], returns[0][1])
        elif promocode:
            # A promocode selects whole orders, so the cards say the money
            # those orders brought in — `grand_total`, the trend's measure
            # under the same filter (`get_revenue_trend`). They summed the
            # orders' lines until 2026-11-27, so under one code the card and
            # the chart beside it gave two totals; returns as ever unnarrowed.
            orders_sql, orders_params = self._build_silver_promocode_summary_query(
                start_date, end_date, sales_type, source_id, promocode)
            _lines_sql, _lines_params, ret_sql, ret_params = (
                self._build_silver_filtered_summary_queries(
                    start_date, end_date, sales_type, source_id,
                    None, None, None,
                ))
            found = await self._pg_silver(orders_sql, orders_params)
            returns = await self._pg_silver(ret_sql, ret_params)
            totals = (found[0][0], found[0][1], returns[0][0], returns[0][1])
        elif source_id and source_id not in self._GOLD_SOURCE_IDS:
            totals = _NO_GOLD_SOURCE_TOTALS
        else:
            totals = await self._pg_gold_summary(
                start_date, end_date, sales_type, source_id)

        total_orders, total_revenue = int(totals[0]), float(totals[1])
        total_returns, returns_revenue = int(totals[2]), float(totals[3])
        avg_check = total_revenue / total_orders if total_orders > 0 else 0
        # The seven keys of the card row; `tests/unit/test_step12_odna_bronza.py`
        # pins the shape.
        return {
            "totalOrders": total_orders,
            "totalRevenue": round(total_revenue, 2),
            "avgCheck": round(avg_check, 2),
            "totalReturns": total_returns,
            "returnsRevenue": round(returns_revenue, 2),
            "startDate": start_date.isoformat(),
            "endDate": end_date.isoformat(),
        }

    async def get_return_orders(
        self,
        start_date: date,
        end_date: date,
        sales_type: str = "retail",
        limit: int = 50
    ) -> List[Dict[str, Any]]:
        """Get list of return orders for a date range.

        Returns list of orders with id, date, amount, status, source.
        """
        # Derive status names from OrderStatus enum (single source of truth)
        STATUS_NAMES = {
            s.value: s.name.replace("_", " ").title()
            for s in OrderStatus.return_statuses()
        }
        # Ensure we have a mapping (safety net)
        STATUS_NAMES.setdefault(19, "Returned")

        params: list = [start_date, end_date]
        where_clauses = [
            "s.order_date BETWEEN ? AND ?",
            "s.is_return = TRUE",
            "s.is_active_source = TRUE"
        ]

        if sales_type != "all":
            where_clauses.append("s.sales_type = ?")
            params.append(sales_type)

        params.append(limit)

        result = await self._dashboard_run(
            _RETURN_ORDERS_SQL.replace("{where}", " AND ".join(where_clauses)),
            params,
        )

        return [
            {
                "id": row[0],
                "date": row[1].isoformat() if row[1] else None,
                "amount": float(row[2] or 0),
                "statusId": row[3],
                "statusName": STATUS_NAMES.get(row[3], f"Status {row[3]}"),
                "source": row[4],
                "buyerId": row[5],
                "buyerName": row[6],
                "buyerPhone": row[7],
                "managerId": row[8],
                "managerName": row[9],
            }
            for row in result
        ]

    # Which source ids the dashboard asks Gold about one at a time: the three
    # DuckDB's Gold carried a channel column for. Postgres's Gold carries every
    # source as a dimension and could answer 3 (Opencart) and 5 (Виставка)
    # too; it is not asked, so a number on screen did not move when the
    # engine did. The trend routes those two to Silver's order grain, which
    # answers them; the summary answers `_NO_GOLD_SOURCE_TOTALS`.
    #
    # The offline store (7, the owner's decision of 2026-11-15) is asked
    # about from its first day: it had no number on screen to keep still, so
    # its summary and trend read Gold's fine rows, which carry it as they
    # carry every source.
    _GOLD_SOURCE_IDS = frozenset({1, 2, 4, OFFLINE_STORE_SOURCE_ID})

    def _build_silver_filtered_summary_queries(
        self,
        start_date: date,
        end_date: date,
        sales_type: str,
        source_id: Optional[int],
        cat_ids: Optional[List[int]],
        brand: Optional[str],
        promocode: Optional[str],
    ) -> Tuple[str, list, str, list]:
        """`/api/summary`'s answer when a product filter is set, as one body.

        Returns `(lines_sql, lines_params, returns_sql, returns_params)` with
        `{order_lines}` and `{silver_orders}` holes, which `_pg_silver`
        renders for Postgres.

        `cat_ids` arrives resolved, by the filter bar's `_category_ids`.

        **Returns are not narrowed by category, brand or promocode**, only by
        date, sales type and source. That is how this branch has always
        answered and the port preserves it exactly; whether a brand's "returns"
        tile should mean that brand's returns is a separate question and is
        deliberately not decided inside a change whose claim is that no number
        moved.
        """
        params: list = [start_date, end_date]
        where = ["l.order_date BETWEEN ? AND ?", "NOT l.is_return", "l.is_active_source"]
        if sales_type != "all":
            where.append("l.sales_type = ?")
            params.append(sales_type)
        if source_id:
            where.append("l.source_id = ?")
            params.append(source_id)
        if cat_ids:
            where.append(f"l.category_id IN ({','.join('?' * len(cat_ids))})")
            params.extend(cat_ids)
        if brand:
            where.append(brand_where(brand, params, "l"))
        if promocode:
            where.append("UPPER(l.promocode) = UPPER(?)")
            params.append(promocode)

        lines_sql = f"""
            SELECT COUNT(DISTINCT l.order_id) AS total_orders,
                   COALESCE(SUM(l.line_amount), 0) AS total_revenue
            FROM {{order_lines}} l
            WHERE {" AND ".join(where)}
        """

        ret_params: list = [start_date, end_date]
        ret_where = ["s.order_date BETWEEN ? AND ?", "s.is_return", "s.is_active_source"]
        if sales_type != "all":
            ret_where.append("s.sales_type = ?")
            ret_params.append(sales_type)
        if source_id:
            ret_where.append("s.source_id = ?")
            ret_params.append(source_id)
        returns_sql = f"""
            SELECT COUNT(DISTINCT s.id), COALESCE(SUM(s.grand_total), 0)
            FROM {{silver_orders}} s
            WHERE {" AND ".join(ret_where)}
        """
        return lines_sql, params, returns_sql, ret_params

    @staticmethod
    def _build_silver_promocode_summary_query(
        start_date: date,
        end_date: date,
        sales_type: str,
        source_id: Optional[int],
        promocode: str,
    ) -> Tuple[str, list]:
        """`(orders, revenue)` of the orders carrying one promocode, at the
        order grain: `grand_total`, as `_build_silver_orders_revenue_query`
        reads it for the trend under the same filter."""
        params: list = [start_date, end_date]
        where = ["s.order_date BETWEEN ? AND ?", "NOT s.is_return", "s.is_active_source"]
        if sales_type != "all":
            where.append("s.sales_type = ?")
            params.append(sales_type)
        if source_id:
            where.append("s.source_id = ?")
            params.append(source_id)
        where.append("UPPER(s.promocode) = UPPER(?)")
        params.append(promocode)
        sql = f"""
            SELECT COUNT(DISTINCT s.id) AS total_orders,
                   COALESCE(SUM(s.grand_total), 0) AS total_revenue
            FROM {{silver_orders}} s
            WHERE {" AND ".join(where)}
        """
        return sql, params

    async def _pg_silver(self, sql: str, params: list) -> List[Tuple]:
        """One Silver-grain query of the dashboard's from Postgres; a failure
        is a refusal naming `dashboard`.

        Rendered here, never by the caller: a caller that picked the fragment
        itself rendered one engine's shape into the other's read once, which
        is how `/marketing` was broken for an hour. One path since step 14's
        S14-06: `KS_READ_SILVER` is not read. The managers screen's Silver
        read is `get_manager_sales_365d`'s own, refused naming `managers`.
        """
        from core import pg_silver_read
        from core.sql_dialect import POSTGRES, render_tables

        try:
            return await pg_silver_read.fetch(render_tables(sql, POSTGRES), params)
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("dashboard", exc)

    def _build_silver_orders_revenue_query(
        self,
        start_date: date,
        end_date: date,
        sales_type: str = "retail",
        source_id: Optional[int] = None,
        promocode: Optional[str] = None,
    ) -> Tuple[str, list]:
        """Revenue at the ORDER grain, for order-level filters Gold cannot express.

        Same measure as Gold's daily series (`_pg_gold_series`) —
        `SUM(grand_total)` over non-return rows on an active source — computed
        from `silver_orders` instead of read from the pre-aggregate. Gold is
        the fast path for the shapes the dashboard asks it about; this is the
        general one.

        Two filters need it, and both used to be a 500 rather than an answer.
        `promocode` has no Gold column at all. And a `source_id` outside
        `_GOLD_SOURCE_IDS` fell to a guard in DuckDB's Gold builder that built
        `SELECT NULL::DATE, 0, 0 WHERE FALSE` while still returning three
        bound parameters, so DuckDB raised
        `Parameter argument/count mismatch` — that is what
        `/api/revenue/trend?source_id=5` did, on the Виставка source worth
        ₴266k that PR #101 had just finished putting back into the numbers.
        (That builder went with DuckDB's Gold reads in step 14's S14-06.)

        Deliberately NOT the line-grain query: an order-level filter selects
        whole orders, so the answer is the money those orders brought in. The
        line-grain query answers a different question and is only correct when
        the filter is line-level.
        """
        params: list = [start_date, end_date]
        where = [
            "order_date BETWEEN ? AND ?",
            "NOT is_return",
            "is_active_source",
        ]

        if sales_type != "all":
            where.append("sales_type = ?")
            params.append(sales_type)

        if source_id:
            where.append("source_id = ?")
            params.append(source_id)

        if promocode:
            where.append("UPPER(promocode) = UPPER(?)")
            params.append(promocode)

        sql = f"""
            SELECT order_date AS day,
                   COALESCE(SUM(grand_total), 0) AS revenue,
                   COUNT(*) AS order_count
            FROM {{silver_orders}}
            WHERE {" AND ".join(where)}
            GROUP BY order_date
            ORDER BY order_date
        """
        return sql, params

    def _build_silver_products_revenue_query(
        self,
        start_date: date,
        end_date: date,
        sales_type: str = "retail",
        source_id: Optional[int] = None,
        category_ids: Optional[List[int]] = None,
        brand: Optional[str] = None,
        promocode: Optional[str] = None,
    ) -> Tuple[str, list]:
        """Build a query against Silver layer for revenue trend with product filters.

        Reads `silver_order_lines`, which keeps distinct order counts correct.
        Returns (sql, params) that SELECTs day, revenue, order_count.
        """
        params: list = [start_date, end_date]
        where_clauses = ["l.order_date BETWEEN ? AND ?", "NOT l.is_return", "l.is_active_source"]

        if sales_type != "all":
            where_clauses.append("l.sales_type = ?")
            params.append(sales_type)

        if source_id:
            where_clauses.append("l.source_id = ?")
            params.append(source_id)

        if category_ids:
            where_clauses.append(f"l.category_id IN ({','.join('?' * len(category_ids))})")
            params.extend(category_ids)

        if brand:
            where_clauses.append(brand_where(brand, params, "l"))

        if promocode:
            # `l`, not `s`: the FROM clause below binds `silver_order_lines l`
            # and nothing else, so `s.promocode` raised
            # `Binder Error: Referenced table "s" not found!` — every request
            # to /api/revenue/trend carrying a promocode was a 500. The other
            # five promocode predicates in this file already say `l`.
            where_clauses.append("UPPER(l.promocode) = UPPER(?)")
            params.append(promocode)

        where_sql = " AND ".join(where_clauses)
        sql = f"""
            SELECT l.order_date AS day,
                   COALESCE(SUM(l.line_amount), 0) AS revenue,
                   COUNT(DISTINCT l.order_id) AS order_count
            FROM {{order_lines}} l
            WHERE {where_sql}
            GROUP BY l.order_date
            ORDER BY l.order_date
        """
        return sql, params

    async def get_manager_sales_365d(self) -> List[Tuple]:
        """`(manager_id, sales_type, revenue)` over the last 365 Kyiv days,
        from Postgres's Silver; a failure is a refusal naming `managers`.

        One path since step 14's S14-06: `KS_READ_SILVER` is not read, and
        DuckDB is never asked.
        """
        from core import pg_silver_read
        from core.sql_dialect import POSTGRES, render_tables

        try:
            return await pg_silver_read.fetch(
                render_tables(_MANAGER_SALES_365D_SQL, POSTGRES), [])
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("managers", exc)

    async def get_revenue_trend(
        self,
        start_date: date,
        end_date: date,
        source_id: Optional[int] = None,
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
        include_comparison: bool = True,
        sales_type: str = "retail",
        compare_type: str = "previous_period",
        promocode: Optional[str] = None,
        granularity: str = "daily",
        period_end: Optional[date] = None,
        through: Optional[date] = None,
    ) -> Dict[str, Any]:
        """Get daily revenue trend for chart.

        `granularity="monthly"` answers one point a calendar month, labelled
        `MM.YYYY`, and says so in `granularity`: the whole history by day is a
        thousand bars whose `dd.mm` labels repeat every year. The first and
        last month hold only their days inside the range. A month has no
        counterpart in a window of the same number of days, so a monthly
        answer carries no comparison.

        **The comparison is the whole period's** (owner's decision,
        2026-11-12). `period_end` is the last day of the period the request
        names when it runs past `end_date`: this month's or this week's last
        day, where `end_date` is today. The comparison window is then that of
        `[start_date, period_end]`, and its series holds every day of it by
        position, day *i* of the period beside day *i* of the window, longer
        than `labels`: the route lays it under the forecast days it appends
        and cuts it back to the labels (`dashboard_service.fit_trend`).
        `through` is the last day that has happened. With it the totals, the
        growth badge, add up only the positions through it, on both sides,
        so this week's Monday to Thursday is set beside last week's Monday
        to Thursday. Without it they add up both whole series, as they did
        before. Until 2026-11-12 the month compared 1–12 November with 20–31
        October and set each forecast day beside the day as many days back
        as there were forecast days: under 19–30 November the line drew 1–12
        November.

        **Two measures live here, and which one you get depends on the filter.**
        That is deliberate, and the response says which one it used.

        - A **line-level** filter — category or brand — selects part of an
          order, and `grand_total` cannot be split by it. The answer is the
          value of the goods sold: `SUM(price_sold * quantity)`. This is what
          brand analytics is for, and the owner ruled on 2026-08-23 that it is
          counted honestly — all goods of that brand across every order in the
          period, whatever the customer paid with.
        - An **order-level** filter — promocode, source, sales_type — selects
          whole orders, so the answer stays money that came in:
          `SUM(grand_total)`.

        The two do not add up to each other and are not meant to: retail goods
        come to ₴57.7M against ₴56.9M of revenue, and 99.4% of that ₴0.8M gap
        is gift certificates, whose goods were paid for when the certificate
        was sold. See `pg_headline_vs_line_items` (`core/pg_warehouse_dq.py`).

        The bug this replaced was not that both exist. It was that
        `use_products` also switched on `promocode` — an order-level filter —
        so applying one silently changed the measure by ₴1.5M lifetime, with
        nothing in the response saying so.
        """
        # Line-level filters only. A promocode selects whole orders and
        # belongs on the order grain; it used to land here and change the
        # measure as a side effect.
        use_lines = bool(category_id or brand)
        gold_can_answer = (
            not promocode
            and (not source_id or source_id in self._GOLD_SOURCE_IDS)
        )

        # Both periods — current and comparison — from one grain, or the
        # growth number becomes a ratio between two different questions. All
        # of it from Postgres (step 14, S14-06): Gold for the shapes it is
        # asked about, otherwise Silver — the order lines for a line-level
        # filter, the order grain for a promocode or a source outside
        # `_GOLD_SOURCE_IDS`.
        monthly = granularity == "monthly"
        if monthly:
            include_comparison = False
        prev_start, prev_end = self._comparison_window(
            start_date, max(end_date, period_end or end_date), compare_type)
        if not use_lines and gold_can_answer:
            results = await self._pg_gold_series(
                start_date, end_date, sales_type, source_id)
            prev_results = (await self._pg_gold_series(
                prev_start, prev_end, sales_type, source_id)
                if include_comparison else [])
        else:
            cat_ids = (await self._category_ids(category_id)
                       if category_id else None)

            def silver_query(a: date, b: date) -> Tuple[str, list]:
                if use_lines:
                    return self._build_silver_products_revenue_query(
                        a, b, sales_type, source_id, cat_ids, brand, promocode)
                return self._build_silver_orders_revenue_query(
                    a, b, sales_type, source_id, promocode)

            results = await self._pg_silver(*silver_query(start_date, end_date))
            prev_results = (await self._pg_silver(*silver_query(prev_start, prev_end))
                            if include_comparison else [])
        daily_data = {row[0]: (float(row[1]), int(row[2])) for row in results}

        # Build labels and data
        labels = []
        data = []
        orders_data = []
        current = start_date
        if monthly:
            for label, revenue_val, orders_val in by_month(start_date, end_date, daily_data):
                labels.append(label)
                data.append(round(revenue_val, 2))
                orders_data.append(orders_val)
            current = end_date + timedelta(days=1)
        while current <= end_date:
            labels.append(current.strftime("%d.%m"))
            revenue_val, orders_val = daily_data.get(current, (0, 0))
            data.append(round(revenue_val, 2))
            orders_data.append(orders_val)
            current += timedelta(days=1)

        datasets = [{
            "label": "This Period",
            "data": data,
            "borderColor": "#16A34A",
            "backgroundColor": "rgba(22, 163, 74, 0.1)",
            "fill": True,
            "tension": 0.3,
            "borderWidth": 2
        }]

        # Add previous period comparison
        if include_comparison:
            # Only need day + revenue for comparison
            prev_daily = {row[0]: float(row[1]) for row in prev_results}

            prev_data = []
            prev_current = prev_start
            while prev_current <= prev_end:
                prev_data.append(round(prev_daily.get(prev_current, 0), 2))
                prev_current += timedelta(days=1)

            datasets.append({
                "label": "Previous Period",
                "data": prev_data,
                "borderColor": "#9CA3AF",
                "backgroundColor": "rgba(156, 163, 175, 0.1)",
                "fill": False,
                "tension": 0.3,
                "borderWidth": 2,
                "borderDash": [5, 5]
            })

        # Build comparison object for v2 frontend
        comparison = None
        if include_comparison and len(datasets) > 1:
            prev_dataset = datasets[1]
            if through is None:
                current_total = sum(data)
                prev_total = sum(prev_dataset["data"])
            else:
                counted = max(0, min(len(data), (through - start_date).days + 1))
                current_total = sum(data[:counted])
                prev_total = sum(prev_dataset["data"][:counted])
            growth_percent = ((current_total - prev_total) / prev_total * 100) if prev_total > 0 else 0

            comparison = {
                "labels": labels,
                "revenue": prev_dataset["data"],
                "orders": [],
                "period": {
                    "start": prev_start.isoformat(),
                    "end": prev_end.isoformat(),
                    "type": compare_type
                },
                "totals": {
                    "current": round(current_total, 2),
                    "previous": round(prev_total, 2),
                    "growth_percent": round(growth_percent, 1)
                }
            }

        result = {
            "labels": labels,
            "revenue": data,
            "orders": orders_data,
            "datasets": datasets,
            # Which of the two measures the numbers above are. A caller
            # that draws them under one axis label without reading this
            # reintroduces the defect: the series steps by ~1.5% when a
            # brand filter goes on, and nothing on screen says why.
            "measure": "goods_value" if use_lines else "revenue",
        }
        if monthly:
            result["granularity"] = "monthly"
        if comparison:
            result["comparison"] = comparison
        return result

    async def get_revenue_customer_split(
        self,
        start_date: date,
        end_date: date,
        source_id: Optional[int] = None,
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
        sales_type: str = "retail",
        promocode: Optional[str] = None,
        granularity: str = "daily",
        include_previous: bool = True,
    ) -> Dict[str, Any]:
        """The trend's sold days, each split into returning and new customers'
        money (`_CUSTOMER_SPLIT_DAILY_SQL` says who is which).

        `end_date` is the last day that has happened: the route passes the
        trend's `through`, min(period's end, today in Kyiv). Only the days
        that sold are answered, keyed as the trend keys its points — the ISO
        date, or under `granularity="monthly"` the trend's `MM.YYYY` — and
        on every one `returning + new` is the trend's revenue for it, under
        the same filters: the slice is `insights_filter_scope`, which picks
        the trend's measure by the trend's rule (`measure` says which).

        `previous_returning_share` is the same share over the same dates a
        year earlier (`_comparison_window`, `year_ago`), with the same
        filters, or None when the caller asks for none
        (`include_previous`, the route's `has_comparison`) or that window
        sold nothing.

        Postgres alone, through the dashboard's router: a failure is a
        refusal naming `dashboard`, as for the trend beside it, and a
        category is resolved by the filter bar's router first.
        """
        cat_ids = (await self._category_ids(category_id)
                   if category_id else None)
        rel, _oid, amt, where, params = insights_filter_scope(
            sales_type, source_id=source_id, category_ids=cat_ids, brand=brand,
            promocode=promocode)

        def query(sql: str, first: date, last: date) -> Tuple[str, List[Any]]:
            clauses = ["x.order_date BETWEEN ? AND ?"] + where
            text = (sql.replace("{rel}", rel).replace("{amt}", amt)
                    .replace("{where}", " AND ".join(clauses)))
            return text, [first, last] + list(params)

        rows = await self._dashboard_run(
            *query(_CUSTOMER_SPLIT_DAILY_SQL, start_date, end_date))

        monthly = granularity == "monthly"
        points: Dict[str, List[float]] = {}
        for day, returning, new in rows:
            key = day.strftime("%m.%Y") if monthly else day.isoformat()
            bucket = points.setdefault(key, [0.0, 0.0])
            bucket[0] += float(returning or 0)
            bucket[1] += float(new or 0)
        returning_total = sum(r for r, _n in points.values())
        new_total = sum(n for _r, n in points.values())

        previous_share: Optional[float] = None
        previous_period: Optional[Dict[str, str]] = None
        if include_previous:
            prev_start, prev_end = self._comparison_window(
                start_date, end_date, "year_ago")
            previous_period = {"start": prev_start.isoformat(),
                               "end": prev_end.isoformat()}
            totals = await self._dashboard_run(
                *query(_CUSTOMER_SPLIT_TOTALS_SQL, prev_start, prev_end))
            if totals:
                previous_share = _returning_share(
                    float(totals[0][0] or 0), float(totals[0][1] or 0))

        return {
            "granularity": "monthly" if monthly else "daily",
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "points": [
                {"date": key, "returning": round(r, 2), "new": round(n, 2)}
                for key, (r, n) in points.items()
            ],
            "returning_total": round(returning_total, 2),
            "new_total": round(new_total, 2),
            "returning_share": _returning_share(returning_total, new_total),
            "previous_returning_share": previous_share,
            "previous_period": previous_period,
            # The trend's two measures, as `get_revenue_trend` names them.
            "measure": "goods_value" if (category_id or brand) else "revenue",
        }

    async def get_sales_by_source(
        self,
        start_date: date,
        end_date: date,
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
        promocode: Optional[str] = None,
        sales_type: str = "retail"
    ) -> Dict[str, Any]:
        """Get sales breakdown by source (from Gold/Silver layers).

        A slice per source of `DOUGHNUT_SOURCE_IDS`: the three online
        channels, and the offline store since the owner's decision of
        2026-11-15 — named as `/reports` names it, coloured as the page
        colours it (`utils/colors.SOURCE_COLORS`). The exhibition still has
        no slice.
        """
        source_names = {sid: _REPORT_SOURCE_NAMES[sid] for sid in DOUGHNUT_SOURCE_IDS}
        source_colors = {1: "#7C3AED", 2: "#2563EB", 4: "#eb4200",
                         OFFLINE_STORE_SOURCE_ID: "#B45309"}

        if category_id or brand or promocode:
            # The line level, because a category or brand is a fact about a
            # line and Gold has folded them away. A promocode alone selects
            # whole orders, so it reads Silver's orders and their
            # `grand_total` — the trend's and the cards' measure under the
            # same filter (2026-11-27; it summed the orders' lines until then).
            line_level = bool(category_id or brand)
            a = "l" if line_level else "s"
            params = [start_date, end_date]
            where_clauses = [f"{a}.order_date BETWEEN ? AND ?", f"NOT {a}.is_return",
                             f"{a}.is_active_source"]

            if sales_type != "all":
                where_clauses.append(f"{a}.sales_type = ?")
                params.append(sales_type)

            if category_id:
                cat_ids = await self._category_ids(category_id)
                where_clauses.append(f"l.category_id IN ({','.join('?' * len(cat_ids))})")
                params.extend(cat_ids)

            if brand:
                where_clauses.append(brand_where(brand, params, "l"))

            if promocode:
                where_clauses.append(f"UPPER({a}.promocode) = UPPER(?)")
                params.append(promocode)

            body = (_SALES_BY_SOURCE_FILTERED_SQL if line_level
                    else _SALES_BY_SOURCE_ORDERS_SQL)
            results = await self._dashboard_run(
                body.replace("{where}", " AND ".join(where_clauses)),
                params,
            )

            labels = []
            orders = []
            revenue = []
            colors = []
            for row in results:
                sid = row[0]
                if sid in source_names:
                    labels.append(source_names[sid])
                    orders.append(int(row[1]))
                    revenue.append(round(float(row[2]), 2))
                    colors.append(source_colors.get(sid, "#999999"))
        else:
            params = [start_date, end_date]
            where_clauses = ["date BETWEEN ? AND ?"]

            if sales_type != "all":
                where_clauses.append("sales_type = ?")
                params.append(sales_type)

            rows = await self._dashboard_run(
                _SALES_BY_SOURCE_GOLD_SQL.replace(
                    "{where}", " AND ".join(where_clauses)),
                params,
            )
            result = rows[0] if rows else (0,) * (2 * len(DOUGHNUT_SOURCE_IDS))

            # `(orders, revenue)` per source, interleaved in
            # `DOUGHNUT_SOURCE_IDS`' order (`channel_measures`); then sorted by
            # revenue desc, stably, so a tie keeps that order.
            source_data = [
                (sid, source_names[sid],
                 int(result[2 * i] or 0), float(result[2 * i + 1] or 0))
                for i, sid in enumerate(DOUGHNUT_SOURCE_IDS)
            ]
            source_data.sort(key=lambda x: x[3], reverse=True)

            labels = [s[1] for s in source_data if s[3] > 0 or s[2] > 0]
            orders = [s[2] for s in source_data if s[3] > 0 or s[2] > 0]
            revenue = [round(s[3], 2) for s in source_data if s[3] > 0 or s[2] > 0]
            colors = [source_colors[s[0]] for s in source_data if s[3] > 0 or s[2] > 0]

        return {
            "labels": labels,
            "orders": orders,
            "revenue": revenue,
            "backgroundColor": colors
        }

    async def get_top_products(
        self,
        start_date: date,
        end_date: date,
        source_id: Optional[int] = None,
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
        promocode: Optional[str] = None,
        limit: int = 10,
        sales_type: str = "retail"
    ) -> Dict[str, Any]:
        """Top products by quantity, from the order-lines level.

        One branch where there were two: the promocode path already read this
        level because `gold_daily_products` has no promocode, and the Gold path
        was a shortcut to the same numbers — 0 differing on quantity across
        every brand, measured.
        """
        params: List[Any] = [start_date, end_date]
        where = ["l.order_date BETWEEN ? AND ?", "NOT l.is_return",
                 "l.is_active_source"]

        if sales_type != "all":
            where.append("l.sales_type = ?")
            params.append(sales_type)
        if source_id:
            where.append("l.source_id = ?")
            params.append(source_id)
        if category_id:
            cat_ids = await self._category_ids(category_id)
            where.append(f"l.category_id IN ({','.join('?' * len(cat_ids))})")
            params.extend(cat_ids)
        if brand:
            where.append(brand_where(brand, params, "l"))
        if promocode:
            where.append("UPPER(l.promocode) = UPPER(?)")
            params.append(promocode)
        params.append(limit)

        results = await self._dashboard_run(
            _TOP_PRODUCTS_SQL.replace("{where}", " AND ".join(where)), params)

        raw_labels = [row[0] or "Unknown" for row in results]
        labels = [self._wrap_label(row[0]) for row in results]
        data = [int(row[1]) for row in results]
        total = sum(data) if data else 1
        percentages = [round(d / total * 100, 1) for d in data]

        return {
            "labels": raw_labels,
            "wrappedLabels": labels,
            "data": data,
            "percentages": percentages,
            "backgroundColor": "#2563EB"
        }

    async def get_categories(self) -> List[Dict[str, Any]]:
        """Root categories for the filter dropdown, from whichever engine."""
        rows = await self._lookups_run(_ROOT_CATEGORIES_SQL)
        return [{"id": row[0], "name": row[1]} for row in rows]

    async def get_child_categories(self, parent_id: int) -> List[Dict[str, Any]]:
        """A parent's children, from whichever engine."""
        rows = await self._lookups_run(_CHILD_CATEGORIES_SQL, [parent_id])
        return [{"id": row[0], "name": row[1]} for row in rows]

    async def get_brands(self) -> List[Dict[str, str]]:
        """Every brand the filter can be set to, plus the unknown bucket.

        Brand analytics has always drawn a bucket for goods with no brand —
        `COALESCE(g.brand, 'Unknown')`, ₴3.5M of retail, fifth by revenue —
        and this list has always left it out, so it was the one slice on the
        chart a user could see and not click into.

        Offered only when there is something in it. Where it lands in the list
        is not decided here — `BrandFilter` sorts the whole list by label — so
        it reads alphabetically in the dropdown, which is where someone
        looking for it would look.
        """
        rows = await self._lookups_run(_BRANDS_SQL)
        brands = [{"name": row[0]} for row in rows]

        unbranded = await self._lookups_run(_UNBRANDED_EXISTS_SQL)
        if unbranded and unbranded[0][0]:
            brands.append({"name": UNKNOWN_BRAND})
        return brands

    async def get_promocodes(self) -> List[Dict[str, str]]:
        """Every promocode the filter can be set to, from whichever engine."""
        rows = await self._lookups_run(_PROMOCODES_SQL)
        return [{"name": row[0]} for row in rows]

    # ─── Helper Methods ───────────────────────────────────────────────────────

    @staticmethod
    def _wrap_label(text: str, max_chars: int = 25) -> List[str]:
        """Wrap long text for chart labels."""
        if not text or len(text) <= max_chars:
            return [text] if text else ["Unknown"]

        words = text.split()
        lines = []
        current_line = ""

        for word in words:
            if len(current_line) + len(word) + 1 <= max_chars:
                current_line = f"{current_line} {word}".strip()
            else:
                if current_line:
                    lines.append(current_line)
                current_line = word

        if current_line:
            lines.append(current_line)

        if len(lines) > 2:
            lines = [lines[0], lines[1][:max_chars-3] + "..."]

        return lines

    # ─── Advanced Analytics Methods ──────────────────────────────────────────────

    async def get_product_performance(
        self,
        start_date: date,
        end_date: date,
        source_id: Optional[int] = None,
        brand: Optional[str] = None,
        promocode: Optional[str] = None,
        sales_type: str = "retail"
    ) -> Dict[str, Any]:
        """Top products by revenue and the category split, from the line level.

        The Gold path this replaces grouped by the *sold* product name, which
        split 193 of 268 products into two rows or more. See the note above the
        bodies: this is a correction, not a transliteration.
        """
        params: List[Any] = [start_date, end_date]
        where = ["l.order_date BETWEEN ? AND ?", "NOT l.is_return",
                 "l.is_active_source"]

        if sales_type != "all":
            where.append("l.sales_type = ?")
            params.append(sales_type)
        if source_id:
            where.append("l.source_id = ?")
            params.append(source_id)
        if brand:
            where.append(brand_where(brand, params, "l"))
        if promocode:
            where.append("UPPER(l.promocode) = UPPER(?)")
            params.append(promocode)

        where_sql = " AND ".join(where)
        top_results = await self._dashboard_run(
            _TOP_PRODUCTS_BY_REVENUE_SQL.replace("{where}", where_sql), params)
        cat_results = await self._dashboard_run(
            _CATEGORY_BREAKDOWN_SQL.replace("{where}", where_sql), params)

        category_colors = ["#7C3AED", "#2563EB", "#16A34A", "#F59E0B", "#eb4200", "#EC4899", "#8B5CF6", "#06B6D4"]
        category_breakdown = {
            "labels": [row[0] for row in cat_results],
            "revenue": [round(float(row[1]), 2) for row in cat_results],
            "quantity": [int(row[2]) for row in cat_results],
            "backgroundColor": category_colors[:len(cat_results)]
        }

        product_colors = "#7C3AED"
        top_by_revenue = {
            "labels": [row[0] for row in top_results],
            "data": [round(float(row[1]), 2) for row in top_results],
            "quantities": [int(row[2]) for row in top_results],
            "backgroundColor": product_colors
        }

        total_revenue = sum(float(row[1]) for row in top_results) if top_results else 0
        total_quantity = sum(int(row[2]) for row in top_results) if top_results else 0

        return {
            "topByRevenue": top_by_revenue,
            "categoryBreakdown": category_breakdown,
            "metrics": {
                "totalProducts": len(top_results),
                "totalRevenue": round(total_revenue, 2),
                "totalQuantity": total_quantity,
                "avgProductRevenue": round(total_revenue / len(top_results), 2) if top_results else 0
            }
        }

    async def get_subcategory_breakdown(
        self,
        start_date: date,
        end_date: date,
        parent_category_name: str,
        source_id: Optional[int] = None,
        brand: Optional[str] = None,
        promocode: Optional[str] = None,
        sales_type: str = "retail"
    ) -> Dict[str, Any]:
        """Get sales breakdown by subcategories for a given parent category."""
        params = [start_date, end_date]
        # This was the last query in the file reading raw `orders`, with its
        # own date conversion, its own return-status list and its own copy of
        # the sales_type rule. The level answers all three, and answers them
        # the way Gold does: `is_return` prefers KeyCRM's status *group*,
        # which is what caught status 20 in July.
        #
        # `is_active_source` beside the source list: the column says "counts
        # as revenue", which since the owner's decision of 2026-11-14 also
        # leaves out a sale to the company's own legal entity, and the list
        # alone would count one in b2b, internal and "all". The list stays as
        # it was — it is narrower than the column (no exhibition), and
        # widening it is not what that decision moved. The offline store
        # joined it with the owner's decision of 2026-11-15, so that its sales
        # type and `source_id=7` drill down to real numbers rather than an
        # empty chart.
        where_clauses = [
            "l.order_date BETWEEN ? AND ?",
            "NOT l.is_return",
            "l.is_active_source",
            # Exclude Opencart (deprecated) and the exhibition.
            f"l.source_id IN (1, 2, 4, {OFFLINE_STORE_SOURCE_ID})",
        ]

        if sales_type != "all":
            where_clauses.append("l.sales_type = ?")
            params.append(sales_type)

        if source_id:
            where_clauses.append("l.source_id = ?")
            params.append(source_id)

        brand_filter = ""
        brand_params: List[Any] = []
        if brand:
            brand_filter = "AND " + brand_where(brand, brand_params, "l")

        promocode_filter = ""
        promocode_params: List[Any] = []
        if promocode:
            promocode_filter = "AND UPPER(l.promocode) = UPPER(?)"
            promocode_params.append(promocode)

        # Base params, then the parent name twice, then the two optional
        # filters — the order the holes appear in the body above.
        final_params = (params + [parent_category_name, parent_category_name]
                        + brand_params + promocode_params)

        results = await self._dashboard_run(
            _SUBCATEGORY_SQL.replace("{where}", " AND ".join(where_clauses))
                            .replace("{brand_filter}", brand_filter)
                            .replace("{promocode_filter}", promocode_filter),
            final_params,
        )

        category_colors = ["#7C3AED", "#2563EB", "#16A34A", "#F59E0B", "#eb4200", "#EC4899", "#8B5CF6", "#06B6D4"]

        return {
            "parentCategory": parent_category_name,
            "labels": [row[0] for row in results],
            "revenue": [round(float(row[1]), 2) for row in results],
            "quantity": [row[2] for row in results],
            "backgroundColor": category_colors[:len(results)]
        }

    async def get_brand_analytics(
        self,
        start_date: date,
        end_date: date,
        source_id: Optional[int] = None,
        sales_type: str = "retail",
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
        promocode: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Top brands by revenue and by quantity, from the order-lines level.

        `orders` is `COUNT(DISTINCT order_id)` here and was a sum of Gold's
        per-product cells before, which counted one order once per product it
        contained — 35.2 % high across the base, measured. See the note above
        the bodies.

        The header's filters narrow it as they narrow `get_top_products`, one
        predicate each: the route passed none until 2026-11-27, so the block
        showed the whole shop's brands under any filter of the page.
        """
        params: List[Any] = [start_date, end_date]
        where = ["l.order_date BETWEEN ? AND ?", "NOT l.is_return",
                 "l.is_active_source"]

        if sales_type != "all":
            where.append("l.sales_type = ?")
            params.append(sales_type)
        if source_id:
            where.append("l.source_id = ?")
            params.append(source_id)
        if category_id:
            cat_ids = await self._category_ids(category_id)
            where.append(f"l.category_id IN ({','.join('?' * len(cat_ids))})")
            params.extend(cat_ids)
        if brand:
            where.append(brand_where(brand, params, "l"))
        if promocode:
            where.append("UPPER(l.promocode) = UPPER(?)")
            params.append(promocode)

        brand_results = await self._dashboard_run(
            _BRAND_ANALYTICS_SQL.replace("{where}", " AND ".join(where)), params)

        brand_colors = ["#7C3AED", "#2563EB", "#16A34A", "#F59E0B", "#eb4200", "#EC4899", "#8B5CF6", "#06B6D4", "#14B8A6", "#EF4444"]

        top_by_revenue = brand_results[:10]
        top_brands_revenue = {
            "labels": [row[0] for row in top_by_revenue],
            "data": [round(float(row[1]), 2) for row in top_by_revenue],
            "quantities": [int(row[2]) for row in top_by_revenue],
            "orders": [int(row[3]) for row in top_by_revenue],
            "backgroundColor": brand_colors[:len(top_by_revenue)]
        }

        # Ordered on the same tiebreaker the body uses, so two engines that
        # returned an equal-quantity pair in either order still agree here.
        sorted_by_qty = sorted(brand_results, key=lambda x: (-int(x[2]), x[0]))[:10]
        top_brands_quantity = {
            "labels": [row[0] for row in sorted_by_qty],
            "data": [int(row[2]) for row in sorted_by_qty],
            "revenue": [round(float(row[1]), 2) for row in sorted_by_qty],
            "backgroundColor": brand_colors[:len(sorted_by_qty)]
        }

        total_revenue = sum(float(row[1]) for row in brand_results)
        total_quantity = sum(int(row[2]) for row in brand_results)
        unique_brands = len([b for b in brand_results if b[0] != "Unknown"])

        top_brand = brand_results[0][0] if brand_results else "N/A"
        top_brand_revenue = float(brand_results[0][1]) if brand_results else 0
        top_brand_share = (top_brand_revenue / total_revenue * 100) if total_revenue > 0 else 0

        return {
            "topByRevenue": top_brands_revenue,
            "topByQuantity": top_brands_quantity,
            "metrics": {
                "totalBrands": unique_brands,
                "topBrand": top_brand,
                "topBrandShare": round(top_brand_share, 1),
                "totalRevenue": round(total_revenue, 2),
                "totalQuantity": total_quantity,
                "avgBrandRevenue": round(total_revenue / unique_brands, 2) if unique_brands > 0 else 0
            }
        }

    # ─── Report Methods ──────────────────────────────────────────────────────

    async def get_report_summary(
        self,
        start_date: date,
        end_date: date,
        sales_type: str = "retail",
        source_id: Optional[int] = None,
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Get per-source breakdown report for a date range."""
        source_names = _REPORT_SOURCE_NAMES

        params: list = [start_date, end_date]
        where_clauses = ["s.order_date BETWEEN ? AND ?", "s.is_active_source"]

        if sales_type != "all":
            where_clauses.append("s.sales_type = ?")
            params.append(sales_type)

        if source_id:
            where_clauses.append("s.source_id = ?")
            params.append(source_id)

        if category_id:
            cat_ids = await self._category_ids(category_id)
            where_clauses.append(f"s.category_id IN ({','.join('?' * len(cat_ids))})")
            params.extend(cat_ids)

        if brand:
            where_clauses.append(brand_where(brand, params, "s"))

        where_sql = " AND ".join(where_clauses)

        need_product_filter = bool(category_id or brand)

        if need_product_filter:
            # Filter orders that contain matching products, then aggregate
            # The level, aliased `s` on purpose: this method shares one
            # predicate between a line-grain filter and an order-grain
            # aggregate, and every clause it can emit — dates, sales_type,
            # source, category, brand — exists on both relations under the
            # same name. The catalog clauses only appear when the product
            # filter is on, which is the only branch that reaches here.
            order_filter_sql = f"""
                SELECT DISTINCT s.order_id AS id
                FROM {{order_lines}} s
                WHERE {where_sql}
            """
            results = await self._reports_run(f"""
                WITH matching_orders AS ({order_filter_sql})
                SELECT
                    s.source_id,
                    COUNT(CASE WHEN NOT s.is_return THEN 1 END) as orders_count,
                    -- Still order-grain, and deliberately so: this counts
                    -- orders, and an order with no line items at all — 323
                    -- of them carry revenue — must still be counted. Rolling
                    -- the whole query onto the level would drop those, which
                    -- is the boundary of what a line level can replace.
                    COALESCE(SUM(CASE WHEN NOT s.is_return THEN (
                        SELECT SUM(op2.quantity) FROM {{order_products}} op2 WHERE op2.order_id = s.id
                    ) ELSE 0 END), 0) as products_sold,
                    COALESCE(SUM(CASE WHEN NOT s.is_return THEN s.grand_total ELSE 0 END), 0) as revenue,
                    COUNT(CASE WHEN s.is_return THEN 1 END) as returns_count
                FROM {{silver_orders}} s
                WHERE s.id IN (SELECT id FROM matching_orders)
                GROUP BY s.source_id
                -- `source_id` closes the sort: revenue can tie, and the
                -- caller renders these rows in order.
                ORDER BY revenue DESC, s.source_id
            """, params)
        else:
            # No product filter: aggregate at order level, products_sold via subquery
            results = await self._reports_run(f"""
                SELECT
                    s.source_id,
                    COUNT(CASE WHEN NOT s.is_return THEN 1 END) as orders_count,
                    COALESCE(SUM(CASE WHEN NOT s.is_return THEN (
                        SELECT SUM(op.quantity) FROM {{order_products}} op WHERE op.order_id = s.id
                    ) ELSE 0 END), 0) as products_sold,
                    COALESCE(SUM(CASE WHEN NOT s.is_return THEN s.grand_total ELSE 0 END), 0) as revenue,
                    COUNT(CASE WHEN s.is_return THEN 1 END) as returns_count
                FROM {{silver_orders}} s
                WHERE {where_sql}
                GROUP BY s.source_id
                ORDER BY revenue DESC, s.source_id
            """, params)

        sources = []
        total_orders = 0
        total_products = 0
        total_revenue = 0.0
        total_returns = 0

        for row in results:
            sid = row[0]
            if sid not in source_names:
                continue
            orders = int(row[1] or 0)
            products = int(row[2] or 0)
            revenue = float(row[3] or 0)
            returns = int(row[4] or 0)
            avg_check = revenue / orders if orders > 0 else 0
            return_rate = returns / (orders + returns) * 100 if (orders + returns) > 0 else 0

            sources.append({
                "source_id": sid,
                "source_name": source_names[sid],
                "orders_count": orders,
                "products_sold": products,
                "revenue": round(revenue, 2),
                "avg_check": round(avg_check, 2),
                "returns_count": returns,
                "return_rate": round(return_rate, 1),
            })

            total_orders += orders
            total_products += products
            total_revenue += revenue
            total_returns += returns

        total_avg_check = total_revenue / total_orders if total_orders > 0 else 0
        total_return_rate = total_returns / (total_orders + total_returns) * 100 if (total_orders + total_returns) > 0 else 0

        return {
            "sources": sources,
            "totals": {
                "orders_count": total_orders,
                "products_sold": total_products,
                "revenue": round(total_revenue, 2),
                "avg_check": round(total_avg_check, 2),
                "returns_count": total_returns,
                "return_rate": round(total_return_rate, 1),
            },
        }

    async def get_report_top_products(
        self,
        start_date: date,
        end_date: date,
        sales_type: str = "retail",
        source_id: Optional[int] = None,
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
        limit: int = 10,
    ) -> List[Dict[str, Any]]:
        """Get top products report with rank, quantity, revenue, orders."""
        params: list = [start_date, end_date]
        where_clauses = ["l.order_date BETWEEN ? AND ?", "NOT l.is_return", "l.is_active_source"]

        if sales_type != "all":
            where_clauses.append("l.sales_type = ?")
            params.append(sales_type)

        if source_id:
            where_clauses.append("l.source_id = ?")
            params.append(source_id)

        if category_id:
            cat_ids = await self._category_ids(category_id)
            where_clauses.append(f"l.category_id IN ({','.join('?' * len(cat_ids))})")
            params.extend(cat_ids)

        if brand:
            where_clauses.append(brand_where(brand, params, "l"))

        params.append(limit)
        where_sql = " AND ".join(where_clauses)

        results = await self._reports_run(f"""
                SELECT
                    COALESCE(l.catalog_product_name, l.product_name, 'Unknown') as product_name,
                    COALESCE(l.sku, '') as sku,
                    SUM(l.quantity) as quantity,
                    COALESCE(SUM(l.line_amount), 0) as revenue,
                    COUNT(DISTINCT l.order_id) as orders_count
            FROM {{order_lines}} l
            WHERE {where_sql}
            GROUP BY COALESCE(l.catalog_product_name, l.product_name, 'Unknown'), COALESCE(l.sku, '')
            -- Ties decide who makes the top-N cut here, so they cannot be
            -- left to the plan. `sku` closes it: two products can share a
            -- name, and then the two engines would keep different rows.
            ORDER BY quantity DESC, product_name, sku
            LIMIT ?
        """, params)

        total_qty = sum(int(row[2] or 0) for row in results)

        return [
            {
                "rank": i + 1,
                "product_name": row[0],
                "sku": row[1],
                "quantity": int(row[2] or 0),
                "percentage": round(int(row[2] or 0) / total_qty * 100, 1) if total_qty > 0 else 0,
                "revenue": round(float(row[3] or 0), 2),
                "orders_count": int(row[4] or 0),
            }
            for i, row in enumerate(results)
        ]

    async def get_report_products_by_source(
        self,
        start_date: date,
        end_date: date,
        sales_type: str = "retail",
        source_id: Optional[int] = None,
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Get all products grouped by source (matches bot Excel format).

        Filtered the way `get_report_top_products` is, clause for clause. The
        CSV summary prints these lists under a summary that honours the
        header's source, category and brand, and until 2026-11-04 the lists
        took none of the three: a summary of one brand listed every brand's
        products.
        """
        source_names = _REPORT_SOURCE_NAMES

        params: list = [start_date, end_date]
        where_clauses = ["l.order_date BETWEEN ? AND ?", "NOT l.is_return", "l.is_active_source"]

        if sales_type != "all":
            where_clauses.append("l.sales_type = ?")
            params.append(sales_type)

        if source_id:
            where_clauses.append("l.source_id = ?")
            params.append(source_id)

        if category_id:
            cat_ids = await self._category_ids(category_id)
            where_clauses.append(f"l.category_id IN ({','.join('?' * len(cat_ids))})")
            params.extend(cat_ids)

        if brand:
            where_clauses.append(brand_where(brand, params, "l"))

        where_sql = " AND ".join(where_clauses)

        results = await self._reports_run(f"""
                SELECT
                    l.source_id,
                    COALESCE(l.catalog_product_name, l.product_name, 'Unknown') as product_name,
                    SUM(l.quantity) as quantity
            FROM {{order_lines}} l
            WHERE {where_sql}
            GROUP BY l.source_id, COALESCE(l.catalog_product_name, l.product_name, 'Unknown')
            -- product_name breaks ties: without it the order among equal
            -- quantities was whatever the plan happened to produce, so the
            -- same report could come out in a different order twice.
            ORDER BY l.source_id, quantity DESC, product_name
        """, params)

        # Group by source
        by_source: Dict[int, list] = {}
        for row in results:
            sid = int(row[0])
            if sid not in source_names:
                continue
            by_source.setdefault(sid, []).append({
                "product_name": row[1],
                "quantity": int(row[2] or 0),
            })

        return by_source

    # ─── Promocode Analytics ─────────────────────────────────────────────────

    async def get_promocode_analytics(
        self,
        start_date: date,
        end_date: date,
        sales_type: str = "retail",
    ) -> Dict[str, Any]:
        """Get promocode performance overview: top codes by revenue, orders, AOV."""
        params = [start_date, end_date]
        where_clauses = [
            "s.order_date BETWEEN ? AND ?",
            "NOT s.is_return",
            "s.is_active_source",
            "s.promocode IS NOT NULL",
            "s.promocode != ''",
        ]

        if sales_type != "all":
            where_clauses.append("s.sales_type = ?")
            params.append(sales_type)

        where_sql = " AND ".join(where_clauses)

        # Per-promocode stats, one row a code however it was typed. The filter
        # matches a code with `UPPER(...) = UPPER(?)`, so `October` and
        # `OCTOBER` are one code to it; grouped as typed, the table split such
        # a code into two rows and `totalCodes` counted both (2026-11-27).
        results = await self._marketing_run(f"""
            SELECT
                UPPER(s.promocode) AS code,
                COUNT(DISTINCT s.id) as orders,
                COALESCE(SUM(s.grand_total), 0) as revenue,
                COUNT(DISTINCT s.buyer_id) as unique_customers
            FROM {{silver_orders}} s
            WHERE {where_sql}
            GROUP BY UPPER(s.promocode)
            -- `code` closes the sort: codes can tie on revenue, and
            -- the two top-10 lists below are cut from this order.
            ORDER BY revenue DESC, code
        """, params)

        # Total orders (with and without promo) for share calculation, and the
        # people who used any code — counted once, here, rather than summed
        # per code: a buyer of two codes is one promo customer, not two.
        total_params = [start_date, end_date]
        total_where = ["s.order_date BETWEEN ? AND ?", "NOT s.is_return", "s.is_active_source"]
        if sales_type != "all":
            total_where.append("s.sales_type = ?")
            total_params.append(sales_type)
        totals = (await self._marketing_run(f"""
            SELECT COUNT(DISTINCT s.id), COALESCE(SUM(s.grand_total), 0),
                   COUNT(DISTINCT CASE WHEN s.promocode IS NOT NULL
                                        AND s.promocode != ''
                                       THEN s.buyer_id END)
            FROM {{silver_orders}} s
            WHERE {" AND ".join(total_where)}
        """, total_params))[0]

        total_all_orders = int(totals[0] or 0)
        total_all_revenue = float(totals[1] or 0)

        promo_colors = [
            "#7C3AED", "#2563EB", "#16A34A", "#F59E0B", "#eb4200",
            "#EC4899", "#8B5CF6", "#06B6D4", "#14B8A6", "#EF4444",
        ]

        promo_total_orders = sum(int(row[1]) for row in results)
        promo_total_revenue = sum(float(row[2]) for row in results)
        promo_total_customers = int(totals[2] or 0)

        # Top 10 by revenue
        top_revenue = results[:10]
        top_by_revenue = {
            "labels": [row[0] for row in top_revenue],
            "data": [round(float(row[2]), 2) for row in top_revenue],
            "orders": [int(row[1]) for row in top_revenue],
            "backgroundColor": promo_colors[:len(top_revenue)],
        }

        # Top 10 by orders
        sorted_by_orders = sorted(results, key=lambda x: x[1], reverse=True)[:10]
        top_by_orders = {
            "labels": [row[0] for row in sorted_by_orders],
            "data": [int(row[1]) for row in sorted_by_orders],
            "revenue": [round(float(row[2]), 2) for row in sorted_by_orders],
            "backgroundColor": promo_colors[:len(sorted_by_orders)],
        }

        # Table: all codes with full metrics
        table = []
        for row in results:
            orders = int(row[1])
            revenue = float(row[2])
            table.append({
                "promocode": row[0],
                "orders": orders,
                "revenue": round(revenue, 2),
                "uniqueCustomers": int(row[3]),
                "aov": round(revenue / orders, 2) if orders > 0 else 0,
            })

        top_code = results[0][0] if results else "N/A"
        top_code_revenue = float(results[0][2]) if results else 0
        top_code_share = (top_code_revenue / total_all_revenue * 100) if total_all_revenue > 0 else 0
        promo_order_share = (promo_total_orders / total_all_orders * 100) if total_all_orders > 0 else 0

        return {
            "topByRevenue": top_by_revenue,
            "topByOrders": top_by_orders,
            "table": table,
            "metrics": {
                "totalCodes": len(results),
                "topCode": top_code,
                "topCodeShare": round(top_code_share, 1),
                "promoOrders": promo_total_orders,
                "promoRevenue": round(promo_total_revenue, 2),
                "promoOrderShare": round(promo_order_share, 1),
                "promoCustomers": promo_total_customers,
                "promoAov": round(promo_total_revenue / promo_total_orders, 2) if promo_total_orders > 0 else 0,
            },
        }

    # ─── Marketing Report ────────────────────────────────────────────────────

    async def get_marketing_report_by_dates(
        self,
        start_date: date,
        end_date: date,
        sales_type: str = "retail",
        category_id: Optional[int] = None,
        brand: Optional[str] = None,
        include_comparison: bool = True,
    ) -> Dict[str, Any]:
        """Get marketing report for arbitrary date range with previous period and YoY comparison.

        `category_id` and `brand` narrow every section to the matching order
        lines. Gold has no product dimension, so a narrowed report reads the
        line level instead — see `_MARKETING_LINES_PERIOD_SQL`.

        `include_comparison=False` reads neither comparison window: both
        periods and their dates come back None (`core.filters.has_comparison`).
        """
        # Previous period: same duration immediately before. Year ago: the
        # same dates a year back, 29 February to 28 February; this used
        # `date.replace(year=...)`, which raised on a range starting or
        # ending on 29 February and answered 500.
        prev_start, prev_end = self._comparison_window(
            start_date, end_date, "previous_period")
        yoy_start, yoy_end = self._comparison_window(start_date, end_date, "year_ago")

        sales_where = "sales_type = ?" if sales_type != "all" else "1=1"
        sales_params = [sales_type] if sales_type != "all" else []

        # The eleven period figures. `{period_measures}` is the one hole here
        # that is not a table name: DuckDB names a channel with a column,
        # Postgres with a `source_id` dimension, and the five scalars must be
        # read from the roll-up rows only — three of them are
        # `COUNT(DISTINCT buyer_id)`, and distinct counts do not add up.
        # Those three are Gold's buyer-days and are not read: the customers
        # come from `_PEOPLE_SQL` below.
        _MONTH_SQL = """
            SELECT
                {period_measures}
            FROM {gold_daily_revenue}
            WHERE date BETWEEN ? AND ? AND %s
        """ % sales_where

        # The window's customers as the dashboard counts them, by its own
        # statement over Silver (`get_customer_insights`): people, each once,
        # new and returning by `is_new_customer`. One person can be both, as
        # on the dashboard: first ever order in the window, and another after
        # it. `tests/integration/test_marketing_counts_people.py` holds the two
        # screens to one answer.
        _PEOPLE_SQL = _INSIGHTS_PERIOD_SQL.replace("{where}", " AND ".join(
            ["s.order_date BETWEEN ? AND ?", "NOT s.is_return",
             "s.is_active_source", "s.buyer_id IS NOT NULL"]
            + (["s.sales_type = ?"] if sales_type != "all" else [])))

        # A product filter: the same eleven figures from the order lines.
        # Resolved before any read, and through the routed `_category_ids`,
        # because `_marketing_run` holds no connection to pass the older one.
        product_filtered = bool(category_id or brand)
        line_filter_sql = ""
        line_filter_params: list = []
        if product_filtered:
            fragments = []
            if category_id:
                cat_ids = await self._category_ids(category_id)
                fragments.append(
                    f"l.category_id IN ({','.join('?' * len(cat_ids))})")
                line_filter_params.extend(cat_ids)
            if brand:
                fragments.append(brand_where(brand, line_filter_params, "l"))
            line_filter_sql = "".join(f" AND {f}" for f in fragments)
        lines_sales_where = "l.sales_type = ?" if sales_type != "all" else "1=1"
        _LINES_SQL = _MARKETING_LINES_PERIOD_SQL.replace(
            "{where}", lines_sales_where + line_filter_sql)

        async def _fetch_month(sd, ed):
                if product_filtered:
                    rows = await self._marketing_run(
                        _LINES_SQL, [sd, ed] + sales_params + line_filter_params,
                    )
                else:
                    rows = await self._marketing_run(
                        _MONTH_SQL, [sd, ed] + sales_params,
                    )
                row = rows[0]
                # The line path counts people itself; Gold cannot.
                people = row[2:5] if product_filtered else (
                    await self._marketing_run(_PEOPLE_SQL, [sd, ed] + sales_params))[0]

                revenue = float(row[0])
                orders = int(row[1])
                customers = int(people[0] or 0)
                new_cust = int(people[1] or 0)
                ret_cust = int(people[2] or 0)

                return {
                    "revenue": round(revenue, 2),
                    "orders": orders,
                    "avg_check": round(revenue / orders, 2) if orders > 0 else 0,
                    "customers": customers,
                    "new_customers": new_cust,
                    "returning_customers": ret_cust,
                    "return_rate": round(ret_cust / customers * 100, 1) if customers > 0 else 0,
                }, {
                    "instagram": {"revenue": round(float(row[5]), 2), "orders": int(row[8])},
                    "telegram": {"revenue": round(float(row[6]), 2), "orders": int(row[9])},
                    "shopify": {"revenue": round(float(row[7]), 2), "orders": int(row[10])},
                }

        current, cur_sources = await _fetch_month(start_date, end_date)
        previous = year_ago = None
        if include_comparison:
            previous, _ = await _fetch_month(prev_start, prev_end)
            year_ago, _ = await _fetch_month(yoy_start, yoy_end)

        # Brands, from the order-line level, by the dashboard's brand card's
        # own statement (`_BRAND_ANALYTICS_SQL`): «Заказов» is the orders that
        # contained the brand, each once (owner's decision, 2026-11-12).
        #
        # Until then this reproduced `gold_daily_products`, DuckDB's table:
        # `COUNT(DISTINCT order_id)` per (date, sales_type, source, product,
        # name-as-sold, category) cell, summed — one order counted once per
        # product of the brand it held. NEOGEN, October 2026, retail: 1 429
        # against 748 orders, the brand card's figure. These numbers go to
        # suppliers. The brand's average check follows, revenue over orders.
        # Revenue and quantity read the same either way.
        # Not `brand_where`: that is the imported helper the line filter above
        # calls, and a local of the same name shadows it for the whole function.
        brand_table_where = ["l.order_date BETWEEN ? AND ?", "NOT l.is_return",
                             "l.is_active_source",
                             ("l.sales_type = ?" if sales_type != "all" else "1=1")
                             + line_filter_sql]
        brand_params = [start_date, end_date] + sales_params + line_filter_params
        brand_results = [
            r for r in await self._marketing_run(
                _BRAND_ANALYTICS_SQL.replace("{where}",
                                             " AND ".join(brand_table_where)),
                brand_params)
            # A brand that sold nothing in the window is not a row, as before.
            if float(r[1]) > 0
        ]

        total_brand_revenue = sum(float(r[1]) for r in brand_results)
        brands = []
        for r in brand_results:
            rev = float(r[1])
            ord_count = int(r[3])
            brands.append({
                "brand": r[0],
                "revenue": round(rev, 2),
                "orders": ord_count,
                "avg_check": round(rev / ord_count, 2) if ord_count > 0 else 0,
                "share_pct": round(rev / total_brand_revenue * 100, 1) if total_brand_revenue > 0 else 0,
            })

        # The target line, read from `app.revenue_goals` in Postgres like the
        # rest of the page (step 14's S14-05), whatever `KS_READ_MARKETING`
        # says. Since S14-00 the goals API writes there directly (chain 7a,
        # a constant), so a target set now shows here at once; and a failure
        # of this read is the page's counted refusal naming `marketing`.
        goal_rows = await self._marketing_run(
            "SELECT goal_amount FROM {revenue_goals} WHERE period_type = 'monthly'"
        )
        monthly_goal = float(goal_rows[0][0]) if goal_rows else None

        # Build sources list
        total_orders = current["orders"]
        total_revenue = current["revenue"]
        sources = []
        for key, name in [("shopify", "Сайт"), ("telegram", "Telegram"), ("instagram", "Instagram")]:
            s = cur_sources[key]
            sources.append({
                "source_name": name,
                "orders": s["orders"],
                "revenue": round(s["revenue"], 2),
                "orders_pct": round(s["orders"] / total_orders * 100, 1) if total_orders > 0 else 0,
                "revenue_pct": round(s["revenue"] / total_revenue * 100, 1) if total_revenue > 0 else 0,
            })
        sources.sort(key=lambda x: x["revenue"], reverse=True)

        # Check if this is a full calendar month (for goal display)
        from calendar import monthrange
        is_full_month = (
            start_date.day == 1
            and end_date.day == monthrange(end_date.year, end_date.month)[1]
            and start_date.month == end_date.month
            and start_date.year == end_date.year
        )

        return {
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "prev_start_date": prev_start.isoformat() if include_comparison else None,
            "prev_end_date": prev_end.isoformat() if include_comparison else None,
            "yoy_start_date": yoy_start.isoformat() if include_comparison else None,
            "yoy_end_date": yoy_end.isoformat() if include_comparison else None,
            "general_sales": {
                "current": current,
                "previous": previous,
                "year_ago": year_ago,
                # The goal is the whole shop's; beside one brand it would
                # read as that brand's target.
                "monthly_goal": (monthly_goal if is_full_month and not product_filtered
                                 else None),
            },
            "product_filter": ({"category_id": category_id, "brand": brand}
                               if product_filtered else None),
            "brands": brands,
            "sources": sources,
        }

    # ─── Expense Methods ─────────────────────────────────────────────────────
