"""One Silver projection, two engines.

Step 05 ends with Silver computed inside Postgres. The naive way to get there
is to write the projection a second time in Postgres dialect, and that is
exactly the mistake charter rule 1 exists to prevent: a rule with two homes is
a rule that will differ. The shortest recorded time it took to differ in this
codebase is **under a day** — #101 updated `sales_type` in one copy of the
Silver projection and not the other.

The good news, found by reading rather than assumed: the projection is almost
entirely ordinary SQL. Between DuckDB and PostgreSQL it differs in exactly
**two** places.

    the Kyiv date   DATE(timezone('Europe/Kyiv', x))     DuckDB
                    (timezone('Europe/Kyiv', x))::date   PostgreSQL

    table names     orders                    bronze.orders
                    managers                  bronze.managers
                    manager_classifications   app.manager_classifications

Everything else — the CASE, the EXISTS subqueries, the status tuple, the
boolean expressions — is identical text. So the projection stays in one place
and takes a dialect.

`timezone(zone, timestamptz)` means the same thing in both engines, which is
the one thing here worth doubting and was checked against production: 1,007
orders have a Kyiv date different from their UTC one, and the two stores agree
on every one of them.

WHY A DIALECT OBJECT AND NOT AN `if postgres:`

Because the difference is data, and writing it as data makes it testable. A
test renders both and asserts they are the same string once the two known
substitutions are undone — which proves there is no *third* divergence, the
thing a branchy implementation could hide indefinitely.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, List, Optional, Sequence, Tuple

from core.duckdb_constants import DISPLAY_TIMEZONE, OFFLINE_STORE_SOURCE_ID, not_own_entity


@dataclass(frozen=True)
class Dialect:
    """Where the Silver projection's tables live, and how it reads a date."""

    name: str
    orders: str
    managers: str
    classifications: str
    silver_orders: str
    # The order-lines level joins three more tables. Same rule as above: the
    # names are the *only* thing allowed to differ between the two renderings.
    order_products: str
    products: str
    categories: str
    # The SMS audience reads four more. `order_lines` is the *rendered* line
    # level — a view in DuckDB, a view in Postgres (revision 0011) — so the
    # audience query selects from a name in both engines and never re-derives
    # it. `offer_stocks` carries the cost side of margin, `marketing_optouts`
    # the promise not to message somebody.
    order_lines: str
    buyers: str
    offer_stocks: str
    marketing_optouts: str
    # Inferred gender (DuckDB migration 0030, revision 0024). A `Dialect` field
    # rather than a name spliced into `filter_sql`, and that is the whole point:
    # the byte-equality test renders the body for both engines and undoes the
    # names, so a divergence here fails loudly. A table name hidden inside a
    # predicate fragment would be invisible to it — the guard passes a constant
    # `filter_sql`.
    buyer_gender: str
    # The SMS tab's own state (revision 0013). Operational, and irreplaceable
    # in `stock_movements`' sense — a frozen roster cannot be recomputed.
    sms_campaigns: str
    sms_campaign_members: str
    sms_audience_presets: str
    sms_dlr_events: str
    # The `/inventory` layer. `sku_inventory_status` is replicated, not
    # mirrored — it is derived from state only DuckDB holds — which is why it
    # sits in `app` rather than `bronze` (revision 0008).
    sku_inventory_status: str
    # The rest of the inventory chain, which stage 4 gives a Postgres writer.
    # `offers` maps an offer to its product and is what `upsert_stocks` reads to
    # stamp `product_id` on a movement; `stock_movements` is the record that
    # exists nowhere else, because KeyCRM serves current stock and no history;
    # `inventory_sku_history` is the daily photograph of the first.
    offers: str
    stock_movements: str
    inventory_sku_history: str
    # The daily stock snapshot behind the trend chart. Replicated, not
    # mirrored, and in `app` for `sku_inventory_status`' reason: the API
    # serves current stock only, so a day the snapshot job did not run is a
    # day that cannot be recovered from KeyCRM (revision 0008).
    inventory_history: str
    # `/inventory`'s turnover KPIs read the revenue Gold directly, and this is
    # the one place the two Golds are not the same shape. DuckDB grains on
    # (date, sales_type) and splits channels into columns; Postgres grains on
    # (date, sales_type, source_id) with `source_id IS NULL` as the roll-up.
    # So a bare `SUM(revenue)` reads correctly in DuckDB and **doubles** in
    # Postgres — measured on production over 30 days: 11,107,040.50 against a
    # true 5,553,520.25. The predicate is a hole rather than a name because
    # that is exactly what differs.
    gold_daily_revenue: str
    gold_revenue_rollup: str
    # The goals a human set. DuckDB writes them; Postgres holds an hourly
    # read replica (revision 0017) — see `core/pg_operational.py`.
    revenue_goals: str
    # What the model predicted, on the day it predicted it. Revision 0025, and
    # the same shape as `revenue_goals`: DuckDB's forecast job writes it and
    # Postgres carries an hourly copy. Not derivable there — re-running the
    # model tomorrow answers a different question.
    revenue_predictions: str
    # The three shared goal tables a smart goal is built from (revision 0025).
    # DuckDB writes them and Postgres carries an hourly copy until chain 7b-3
    # (`core/pg_forecast_write.py`) moves their writer; while it does, every
    # statement carrying one of these holes reads Postgres.
    seasonal_indices: str
    growth_metrics: str
    weekly_patterns: str
    # `/traffic`. `order_utm` is shipped rather than derived — its body is a
    # Python parser, not SQL (revision 0018) — and it is 1:1 with the order,
    # which is what lets the traffic reads fold it against `silver_orders`
    # instead of against a Gold this store deliberately does not have.
    order_utm: str
    # The ad spend behind ROAS. Irreplaceable and empty: zero rows in
    # production as of 2026-09-07, so the endpoint's job on both engines is to
    # return the same "no spend data" rather than an error from one of them.
    manual_expenses: str
    # `/expenses`. These two are the opposite of the one above: KeyCRM serves
    # them, so they are mirrored into `bronze` (revision 0020) rather than
    # replicated into `app`.
    expenses: str
    expense_types: str
    # A namespace, not a name: the eleven inventory views reference each other,
    # so one prefix does the work of eleven holes. Empty in DuckDB, which has
    # no schemas to speak of; `gold.` in Postgres.
    inventory_views: str
    # A format template with one `{column}` hole. Not a function, so the whole
    # dialect stays comparable, printable and trivially frozen.
    date_template: str

    def kyiv_date(self, column: str) -> str:
        """The order's calendar date in the timezone the business reads."""
        return self.date_template.format(column=column, zone=DISPLAY_TIMEZONE)


DUCKDB = Dialect(
    name="duckdb",
    orders="orders",
    managers="managers",
    classifications="manager_classifications",
    silver_orders="silver_orders",
    order_products="order_products",
    products="products",
    categories="categories",
    order_lines="silver_order_lines",
    buyers="buyers",
    offer_stocks="offer_stocks",
    marketing_optouts="marketing_optouts",
    buyer_gender="buyer_gender",
    sms_campaigns="sms_campaigns",
    sms_campaign_members="sms_campaign_members",
    sms_audience_presets="sms_audience_presets",
    sms_dlr_events="sms_dlr_events",
    sku_inventory_status="sku_inventory_status",
    offers="offers",
    stock_movements="stock_movements",
    inventory_sku_history="inventory_sku_history",
    inventory_history="inventory_history",
    gold_daily_revenue="gold_daily_revenue",
    # Every row is a roll-up here: this Gold has no source dimension.
    gold_revenue_rollup="TRUE",
    revenue_goals="revenue_goals",
    revenue_predictions="revenue_predictions",
    seasonal_indices="seasonal_indices",
    growth_metrics="growth_metrics",
    weekly_patterns="weekly_patterns",
    order_utm="silver_order_utm",
    manual_expenses="manual_expenses",
    expenses="expenses",
    expense_types="expense_types",
    inventory_views="",
    # Byte-for-byte what `core.duckdb_constants._date_in_kyiv` has always
    # emitted. Changing it here changes stored Silver on the next rebuild.
    date_template="DATE(timezone('{zone}', {column}))",
)

POSTGRES = Dialect(
    name="postgres",
    # `bronze` is landing from KeyCRM; `app` is what nothing can decide again.
    # `postgres/initdb/30-app.sql` draws that line — see revision 0005 for why
    # the classification sits on the other side of it from the managers.
    orders="bronze.orders",
    managers="bronze.managers",
    classifications="app.manager_classifications",
    silver_orders="silver.orders",
    order_products="bronze.order_products",
    products="bronze.products",
    categories="bronze.categories",
    order_lines="silver.order_lines",
    buyers="bronze.buyers",
    offer_stocks="bronze.offer_stocks",
    marketing_optouts="app.marketing_optouts",
    buyer_gender="app.buyer_gender",
    sms_campaigns="app.sms_campaigns",
    sms_campaign_members="app.sms_campaign_members",
    sms_audience_presets="app.sms_audience_presets",
    sms_dlr_events="app.sms_dlr_events",
    sku_inventory_status="app.sku_inventory_status",
    # `bronze`, because an offer is a KeyCRM payload; the other two are
    # `app`, because nothing can decide them again — a movement not
    # recorded when it happened is gone, and a snapshot is a moment that
    # has passed.
    offers="bronze.offers",
    stock_movements="app.stock_movements",
    inventory_sku_history="app.inventory_sku_history",
    inventory_history="app.inventory_history",
    gold_daily_revenue="gold.daily_revenue",
    gold_revenue_rollup="source_id IS NULL",
    revenue_goals="app.revenue_goals",
    revenue_predictions="app.revenue_predictions",
    seasonal_indices="app.seasonal_indices",
    growth_metrics="app.growth_metrics",
    weekly_patterns="app.weekly_patterns",
    order_utm="silver.order_utm",
    manual_expenses="app.manual_expenses",
    expenses="bronze.expenses",
    expense_types="bronze.expense_types",
    inventory_views="gold.",
    # `DATE(x)` also exists in PostgreSQL, but the cast is what the rest of
    # this repository's Postgres SQL uses, so it reads the same as its
    # neighbours in `core/reconciliation_io.py`.
    date_template="(timezone('{zone}', {column}))::date",
)




# ─── The day the business is in ─────────────────────────────────────────────
#
# `CURRENT_DATE` is not the same day in both engines, and the difference is
# invisible for twenty-one hours out of twenty-four. The production `web`
# container runs `TZ=Europe/Kyiv`, so DuckDB's `CURRENT_DATE` is Kyiv's day;
# the Postgres server answers in UTC. Measured on production, 2026-08-31:
# DuckDB `Europe/Kyiv`, Postgres `UTC`. **Between 21:00 and midnight UTC they
# name different days**, and every `days_since_sale`, every aging bucket and
# every 30/90-day window moves by one on whichever engine is answering.
#
# A differential test cannot find this: under the gate both engines sit in the
# same timezone, so both are wrong together. It was found by asking the two
# production containers what day it was.
#
# It is **not** a dialect hole, because both engines accept this expression and
# mean the same thing by it — checked on DuckDB 1.5.5 and PostgreSQL 17.2,
# including from a session pinned to UTC+14, where `CURRENT_DATE` is already
# tomorrow and this is not. So the body keeps one text, and the answer stops
# depending on an environment variable in a container.
TODAY_IN_KYIV = f"(now() AT TIME ZONE '{DISPLAY_TIMEZONE}')::date"

# ─── A number the gateway keeps rejecting ───────────────────────────────────
#
# TurboSMS reports REJECTD (or, from its older delivery reports, Rejected) for
# a number the operator refused. One rejection can be a temporary block, and
# an opt-out is a promise to a person that is never taken back — so neither
# of those is the answer. What the delivery reports say is: of 38 numbers
# rejected in a campaign up to 2026-10-17, 15 were messaged again later and
# all 15 were rejected again, none delivered. So a number rejected in two
# DIFFERENT campaigns is left out of every audience, read from the reports at
# each preview (`ok_reachable`), never written anywhere: no opt-out row, so
# `app.marketing_optouts` stays a list of people's own requests, and a change
# of this rule changes the next audience without a migration or a clean-up.
SMS_REJECTED_STATUSES = ("REJECTD", "Rejected")
SMS_UNREACHABLE_AFTER_CAMPAIGNS = 2

# ─── How each driver spells a bound parameter ───────────────────────────────
#
# The shared bodies keep DuckDB's `?` and are renumbered on their way to
# asyncpg. That is a property of the drivers, not of any one query, so it
# lives beside the dialects rather than inside the first module that needed
# it — `/sms` wrote it, `/inventory` is the second caller, and an import of
# the SMS module from the inventory one would be a dependency that means
# nothing.

def numbered(sql: str) -> str:
    """`?` placeholders rewritten as `$1 … $n` for asyncpg.

    Both drivers bind positionally, so the order the caller assembled the
    parameters in is the order they bind in — there is no mapping to keep in
    step, which is the whole reason the shared body keeps `?` rather than
    growing a per-driver placeholder hole.

    **Comments and string literals are skipped, and that is not tidiness.** A
    plain scan reads a `?` inside a `--` comment as a placeholder, consumes a
    number for it, and shifts every real parameter after it by one — silently,
    into a query that still runs. It cost a debugging round here: a comment
    added to explain a cast contained the words `? + INTERVAL`, and the query
    then bound the attribution window to the wrong argument. Nothing about the
    failure pointed at the comment.

    The same hazard in the other direction is why literals are skipped too,
    though the bodies here bind every value rather than interpolating any.
    """
    out: List[str] = []
    n = 0
    in_line_comment = False
    in_literal = False
    i = 0
    while i < len(sql):
        char = sql[i]
        if in_line_comment:
            if char == "\n":
                in_line_comment = False
            out.append(char)
        elif in_literal:
            if char == "'":
                in_literal = False
            out.append(char)
        elif char == "-" and sql[i:i + 2] == "--":
            in_line_comment = True
            out.append(char)
        elif char == "'":
            in_literal = True
            out.append(char)
        elif char == "?":
            n += 1
            out.append(f"${n}")
        else:
            out.append(char)
        i += 1
    return "".join(out)

# ─── The order-lines level, one body for two engines ────────────────────────
#
# Step 2 of «Одна бронза» needs the line level in Postgres, and the line level
# already exists in DuckDB as a view. Same charter-rule-1 move as the Silver
# projection above: one body, the table names as the only difference. DuckDB
# renders it into `SILVER_ORDER_LINES_VIEW_SQL`; migration 0011 froze the
# Postgres rendering as `silver.order_lines`, and a test re-renders this
# template and asserts the two agree — the same contract revision 0010 has
# with `core/pg_order_versions.py`.

_ORDER_LINES_BODY = """SELECT
    op.id                                        AS line_id,
    op.order_id,
    op.product_id,
    op.name                                      AS product_name,  -- as sold
    op.quantity,
    op.price_sold,
    CAST(op.quantity * op.price_sold AS DECIMAL(14, 2)) AS line_amount,
    -- the order, denormalised: every predicate a page applies to
    -- revenue applies here too, and re-deriving them was the bug
    s.order_date,
    s.ordered_at,
    s.sales_type,
    s.source_id,
    s.source_name,
    s.is_return,
    s.is_active_source,
    s.buyer_id,
    s.manager_id,
    s.is_new_customer,
    s.buyer_first_order_date,
    s.promocode,
    s.grand_total                                AS order_grand_total,
    -- the catalog, denormalised. 8.2 % of lines carry no product_id and
    -- 31 % no category; both stay NULL rather than being dropped, which
    -- is the difference between a level and a filter.
    p.name                                       AS catalog_product_name,
    p.brand,
    p.sku,
    p.category_id,
    c.name                                       AS category_name,
    c.parent_id                                  AS parent_category_id,
    parent_c.name                                AS parent_category_name
FROM {order_products} op
JOIN {silver_orders} s ON s.id = op.order_id
LEFT JOIN {products} p ON p.id = op.product_id
LEFT JOIN {categories} c ON c.id = p.category_id
LEFT JOIN {categories} parent_c ON parent_c.id = c.parent_id"""


# ─── the monthly report's period figures ─────────────────────────────────────
#
# Eleven numbers over a date window: five that describe the period and six that
# split it by channel. The five are the same measure in both engines and differ
# only in *which rows* carry them; the six do not exist as columns in Postgres
# at all.
#
# That is the one place the two Golds genuinely differ in shape, and it was a
# decision: DuckDB names a channel by writing a column for it, Postgres carries
# `source_id` as a dimension with `source_id IS NULL` as the roll-up. Source 5
# (Виставка) is the standing proof of why — ₴266,059.00 that sits in `revenue`
# and in none of the three channel columns.
#
# So this is a fragment per engine rather than a table name, and the ordering
# of the eleven items is the contract: the caller unpacks positionally.
#
# THE TRAP, AND WHY THE ROLL-UP FILTER IS NOT OPTIONAL
#
# Three of the five are `COUNT(DISTINCT buyer_id)`, and distinct counts do not
# add up. Summing the per-source rows overstates `unique_customers` in 29 of
# 2,107 production cells, `new_customers` in 12, `returning_customers` in 17 —
# each by one buyer who used two channels in a day. The Postgres rendering
# therefore reads the five from the roll-up rows *only*, which is what
# `{rollup}` already means everywhere else in this file.
_PERIOD_MEASURES = ("revenue", "orders_count", "unique_customers",
                    "new_customers", "returning_customers")
_CHANNELS = (("instagram", 1), ("telegram", 2), ("shopify", 4))

# The sources `/dashboard`'s three charts by source draw a slice for: the
# three channels above, then the offline store (KeyCRM source 7, a sales type
# of its own by the owner's decision of 2026-11-15). Not `_CHANNELS` itself:
# that tuple is also the marketing report's channel rows, which go to
# suppliers, and the channel totals of the Monday report, the assistant and
# the forecast, and widening any of them is a decision of its own. Without the
# store here the doughnut was empty under `sales_type=offline`, and under
# `all` the store's money was in the summary card and in no slice, so every
# channel's share of the slices read high. The exhibition (5) has never had a
# slice, and still has none.
DOUGHNUT_SOURCE_IDS: Tuple[int, ...] = (
    tuple(sid for _name, sid in _CHANNELS) + (OFFLINE_STORE_SOURCE_ID,))


def render_tables(sql: str, dialect: Dialect, **extra: Any) -> str:
    """Fill a body's table holes for one engine.

    The holes every ported read uses, in one place. It began as a method on
    `RevenueMixin` for `/reports`, gained `/marketing`, and a third consumer
    (`/margin`) is where a helper living on one mixin and reached through
    `self` from another stops being an arrangement and becomes an accident.

    `period_measures` is the one hole that is not a name — the two Golds differ
    in shape there — and it is computed from the dialect being rendered rather
    than passed in. That is not tidiness: it was a caller's argument for an
    hour, and the `/marketing` fallback was broken the whole time, because the
    caller picked the fragment from the flag and a Postgres fault then fell
    back to DuckDB carrying `FILTER (WHERE source_id IS NULL)`.
    """
    return sql.format(
        silver_orders=dialect.silver_orders,
        order_lines=dialect.order_lines,
        order_products=dialect.order_products,
        products=dialect.products,
        categories=dialect.categories,
        offer_stocks=dialect.offer_stocks,
        gold_daily_revenue=dialect.gold_daily_revenue,
        gold_revenue_rollup=dialect.gold_revenue_rollup,
        revenue_goals=dialect.revenue_goals,
        revenue_predictions=dialect.revenue_predictions,
        seasonal_indices=dialect.seasonal_indices,
        growth_metrics=dialect.growth_metrics,
        weekly_patterns=dialect.weekly_patterns,
        order_utm=dialect.order_utm,
        manual_expenses=dialect.manual_expenses,
        expenses=dialect.expenses,
        expense_types=dialect.expense_types,
        period_measures=marketing_period_measures(dialect),
        channel_measures=channel_measures(dialect),
        buyers=dialect.buyers,
        managers=dialect.managers,
        offers=dialect.offers,
        orders=dialect.orders,
        stock_movements=dialect.stock_movements,
        sku_inventory_status=dialect.sku_inventory_status,
        inventory_sku_history=dialect.inventory_sku_history,
        inventory_history=dialect.inventory_history,
        **extra,
    )


# ─── The /inventory status rebuild, one body ────────────────────────────────
#
# Six tables joined into one row per offer, and the only rule in the inventory
# chain that is SQL rather than Python — `plan_stock_movements` is the other
# half and lives in `core/landing_rows.py`.
#
# `first_seen_at` is why this is a DELETE + INSERT…SELECT and not an upsert:
# the value is carried forward out of the table's OWN previous contents, so the
# rebuild has to read what it is about to destroy. In DuckDB that is a TEMP
# table; in Postgres the same thing, and the `ON COMMIT DROP` is what makes the
# caller's transaction the only owner. Lose that carry-forward and every SKU's
# first-seen date resets to its first order date or today — in both stores
# within the hour, because the hourly replication full-replaces from whichever
# one wrote last. That is the failure the surrounding transaction exists to
# prevent, and it is the reason this body is shared rather than rewritten.
#
# The status tuple is spelled here rather than taken from `RETURN_STATUS_IDS`
# because it is NOT that list: last_sale_date excludes four cancelled states
# and deliberately keeps 15 and 18. Changing it changes what "last sold" means.
# It also keeps an order to the company's own legal entity, which the owner's
# decision of 2026-11-14 takes out of revenue: when a product last left the
# warehouse is a stock fact, and goods sent to the other entity left it.
_SKU_STATUS_REBUILD_BODY = """
    INSERT INTO {sku_inventory_status} (
        offer_id, product_id, sku, name, brand, category_id,
        quantity, reserve, price, purchased_price,
        last_sale_date, first_seen_at, updated_at, last_stock_out_at
    )
    SELECT
        os.id AS offer_id,
        COALESCE(o.product_id, 0) AS product_id,
        COALESCE(os.sku, CAST(os.id AS VARCHAR)) AS sku,
        p.name,
        p.brand,
        p.category_id,
        os.quantity,
        os.reserve,
        COALESCE(os.price, 0) AS price,
        os.purchased_price,
        pls.last_sale_date,
        COALESCE(
            (SELECT first_seen_at FROM _tmp_first_seen WHERE offer_id = os.id),
            fod.first_order_date,
            {today}
        ) AS first_seen_at,
        CURRENT_TIMESTAMP AS updated_at,
        smo.last_stock_out_date AS last_stock_out_at
    FROM {offer_stocks} os
    LEFT JOIN {offers} o ON os.id = o.id
    LEFT JOIN {products} p ON o.product_id = p.id
    LEFT JOIN (
        SELECT
            op.product_id,
            MAX({ordered_date}) AS last_sale_date
        FROM {order_products} op
        JOIN {orders} ord ON op.order_id = ord.id
        WHERE ord.status_id NOT IN (19, 22, 21, 23)
        GROUP BY op.product_id
    ) pls ON o.product_id = pls.product_id
    LEFT JOIN (
        SELECT
            op2.product_id,
            MIN({ordered_date2}) AS first_order_date
        FROM {order_products} op2
        JOIN {orders} ord2 ON op2.order_id = ord2.id
        GROUP BY op2.product_id
    ) fod ON o.product_id = fod.product_id
    LEFT JOIN (
        SELECT
            offer_id,
            MAX({recorded_date}) AS last_stock_out_date
        FROM {stock_movements}
        WHERE movement_type = 'stock_out'
        GROUP BY offer_id
    ) smo ON os.id = smo.offer_id
"""


def sku_status_rebuild_select(dialect: Dialect) -> str:
    """The rebuild's INSERT…SELECT, for one engine.

    `CURRENT_DATE` is not portable through this project's rules — it reads the
    session's zone, and the two engines run in different ones — so the default
    comes from `TODAY_IN_KYIV`, which both render as the warehouse's date. The
    three date expressions are the dialect's own Kyiv template.
    """
    return render_tables(
        _SKU_STATUS_REBUILD_BODY,
        dialect,
        today=TODAY_IN_KYIV,
        ordered_date=dialect.kyiv_date("ord.ordered_at"),
        ordered_date2=dialect.kyiv_date("ord2.ordered_at"),
        recorded_date=dialect.kyiv_date("recorded_at"),
    )


def marketing_period_measures(dialect: Dialect) -> str:
    """The eleven select items, in the order the caller unpacks them: the
    five period measures off the roll-up row, then the channels off the fine
    rows — Postgres' Gold, where a channel is the `source_id` dimension.

    DuckDB's Gold, where a channel was a column, had a rendering of its own
    until step 14's S14-07: no DuckDB body carries `{period_measures}` or
    `{channel_measures}` since the routers that read DuckDB's Gold went
    (S14-05, S14-06), so that branch went with them. `render_tables` still
    fills both holes for any dialect; for DuckDB the text is never run.
    """
    rollup = dialect.gold_revenue_rollup
    items = [f"COALESCE(SUM({m}) FILTER (WHERE {rollup}), 0)"
             for m in _PERIOD_MEASURES]
    return ",\n        ".join(items + _channel_items(dialect))


def channel_measures(dialect: Dialect) -> str:
    """Orders and revenue per source of `DOUGHNUT_SOURCE_IDS`, in its order.

    Eight select items — `(orders, revenue)` for Instagram, Telegram, Shopify
    and the offline store, interleaved, which is the order `/dashboard`'s
    doughnut unpacks (six, the three channels, until the owner's decision of
    2026-11-15). The eleven-item `marketing_period_measures` groups them
    differently because its caller does, so the shared thing between them is
    not the string: it is `_channel_items`, the one place that knows a channel
    is a *dimension* in Postgres' Gold (it was a *column* in DuckDB's, until
    step 14's S14-07).

    Splitting it that way rather than reusing the eleven wholesale is the
    charter's rule 1 read literally. Two callers wanting different orderings of
    the same measures is not a reason to teach one of them the other's shape —
    but it is exactly a reason for both to render the channel from one home,
    because the day somebody adds a fourth channel column is the day two
    hand-written copies stop agreeing.
    """
    items = _channel_items(dialect, DOUGHNUT_SOURCE_IDS)
    count = len(DOUGHNUT_SOURCE_IDS)
    rev, orders = items[:count], items[count:]
    return ",\n        ".join(
        item for pair in zip(orders, rev) for item in pair
    )


def _channel_items(
    dialect: Dialect, sources: Optional[Sequence[int]] = None,
) -> List[str]:
    """The revenues then the order counts, one per source — the three
    channels of `_CHANNELS` unless `sources` names others.

    The only place in the repository that knows how a channel is spelled in
    Gold. Postgres carries `source_id` and can name any source — which is why
    source 5 (Виставка) is ₴266,059.00 that lived in DuckDB's `revenue` and in
    none of its three channel columns. DuckDB's spelling, a column per
    channel, went with step 14's S14-07 (`marketing_period_measures` says
    why); `dialect` is still taken, so the holes render for any.
    """
    ids = [sid for _name, sid in _CHANNELS] if sources is None else list(sources)
    return ([f"COALESCE(SUM(revenue) FILTER (WHERE source_id = {sid}), 0)"
             for sid in ids]
            + [f"COALESCE(SUM(orders_count) FILTER (WHERE source_id = {sid}), 0)"
               for sid in ids])


def channel_totals_items(dialect: Dialect) -> "List[Tuple[str, str, str]]":
    """`(display name, revenue expression, orders expression)` per channel.

    A third arrangement of `_channel_items`, beside `channel_measures` and
    `marketing_period_measures`, and a third rather than a reuse for the reason
    written there: two callers wanting different orderings of the same measures
    is not a reason to teach one of them the other's shape. The weekly report
    pairs each channel's revenue with its own order count and needs the label;
    the doughnut wants them interleaved and flat.

    What all three share is `_channel_items` — the one place that knows a
    channel is a dimension in Postgres' Gold.

    Note for callers: the Postgres spelling is `SUM(...) FILTER (WHERE
    source_id = n)`, which selects the *fine* rows. A query using these must
    therefore NOT also carry `{gold_revenue_rollup}` — that predicate keeps the
    roll-up row, which has no source_id and would filter to nothing.
    """
    items = _channel_items(dialect)
    revenues, orders = items[:len(_CHANNELS)], items[len(_CHANNELS):]
    return [
        (name.title(), revenues[i], orders[i])
        for i, (name, _sid) in enumerate(_CHANNELS)
    ]


def order_lines_select(dialect: Dialect) -> str:
    """The order-lines SELECT, rendered for one engine."""
    return _ORDER_LINES_BODY.format(
        order_products=dialect.order_products,
        silver_orders=dialect.silver_orders,
        products=dialect.products,
        categories=dialect.categories,
    )


# ─── The SMS audience, one body for two engines ─────────────────────────────
#
# The segmentation was DuckDB-only text, and moving `/sms` off DuckDB meant
# either writing it a second time in Postgres dialect — charter rule 1's exact
# prohibition, and the projection above records that a duplicated rule here
# diverged in under a day — or finding a text both engines accept.
#
# Both engines accept one, and that was measured rather than hoped for. Six
# constructs looked like they would force a dialect, and every one of them has
# a portable spelling that DuckDB and PostgreSQL agree on:
#
#   QUALIFY rn = 1          -> a subquery with WHERE rn = 1
#   list_slice/list_transform -> ARRAY(SELECT … FROM unnest(agg[1:3]))
#   DATEDIFF('day', a, b)   -> (b - a)
#   FILTER (expr)           -> FILTER (WHERE expr)
#   ROUND(x, 2)             -> ROUND(x::numeric, 2)
#   RIGHT JOIN … ON TRUE    -> identical already
#
# The array one is the one worth doubting, because it nests an aggregate inside
# a scalar subquery under a GROUP BY. Checked on DuckDB 1.5.5 and PostgreSQL
# 17.2 against the same rows, including a name long enough to truncate: the two
# produce **byte-identical** strings, U+2026 included.
#
# So the table names are again the only difference, and a test renders both and
# asserts they are the same string once the names are undone — which is what
# proves there is no seventh divergence hiding.
_SMS_SEGMENTS_BODY = """
            WITH line_items AS (
                SELECT
                    l.order_id,
                    l.buyer_id,
                    l.order_date,
                    l.order_grand_total AS grand_total,
                    l.line_amount AS line_revenue,
                    CASE WHEN os.purchased_price > 0
                         THEN os.purchased_price * l.quantity END AS line_cogs
                FROM {order_lines} l
                -- One cost row per SKU: only an offer's id is unique in
                -- offer_stocks, and a SKU on two offers repeated its lines,
                -- both costs and all. The same source as margin's `_SKU_COST`.
                LEFT JOIN (
                    SELECT sku, MAX(purchased_price) AS purchased_price
                    FROM {offer_stocks}
                    WHERE sku IS NOT NULL
                    GROUP BY sku
                ) os ON os.sku = l.sku
                WHERE l.buyer_id IS NOT NULL
                  AND NOT l.is_return
                  -- Same revenue definition the Gold layer uses: deprecated
                  -- sources (Opencart et al.) must not inflate LTV or recency.
                  AND l.is_active_source
                  {sales_type_filter}
            ),
            allocated AS (
                -- Order-level discounts live in grand_total, not in the line
                -- prices (line totals run ~1.5% above grand_total), so spread
                -- each order's grand_total across its lines pro rata. That
                -- charges the discount to margin, which is where it belongs:
                -- a customer who only ever buys on discount is worth less.
                SELECT
                    buyer_id, order_id, order_date, line_cogs,
                    COALESCE(
                        grand_total * line_revenue
                            / NULLIF(SUM(line_revenue) OVER (PARTITION BY order_id), 0),
                        0
                    ) AS revenue
                FROM line_items
            ),
            order_totals AS (
                SELECT buyer_id, order_id, order_date, SUM(revenue) AS order_total
                FROM allocated
                GROUP BY buyer_id, order_id, order_date
            ),
            last_order AS (
                -- What the customer bought last: the hook an SMS is written
                -- around. A ranked subquery rather than QUALIFY, which only
                -- DuckDB has.
                SELECT buyer_id, order_id, order_total
                FROM (
                    SELECT buyer_id, order_id, order_total,
                           ROW_NUMBER() OVER (
                               PARTITION BY buyer_id ORDER BY order_date DESC, order_id DESC
                           ) AS rn
                    FROM order_totals
                ) ranked
                WHERE rn = 1
            ),
            last_order_items AS (
                -- Names run long (up to ~4k chars per order), so keep the three
                -- biggest lines, truncate each, and note how many were left out.
                SELECT
                    lo.buyer_id,
                    lo.order_id AS last_order_id,
                    lo.order_total AS last_order_total,
                    COUNT(*) AS last_order_item_count,
                    array_to_string(ARRAY(
                        SELECT CASE WHEN length(x) > 60
                                    THEN left(x, 57) || chr(8230) ELSE x END
                        FROM unnest(
                            (array_agg(l.product_name ORDER BY l.quantity DESC,
                                       l.product_name))[1:3]
                        ) AS t(x)
                    ), ' | ') AS last_order_items
                FROM last_order lo
                JOIN {order_lines} l ON l.order_id = lo.order_id
                GROUP BY lo.buyer_id, lo.order_id, lo.order_total
            ),
            cust AS (
                SELECT
                    buyer_id,
                    COUNT(DISTINCT order_id) AS orders,
                    SUM(revenue) AS revenue_ltv,
                    -- Uncosted lines drop out of margin but stay in revenue;
                    -- cost_coverage exposes how much of the customer is costed.
                    COALESCE(SUM(revenue - line_cogs) FILTER (WHERE line_cogs IS NOT NULL), 0)
                        AS margin_ltv,
                    COALESCE(SUM(revenue) FILTER (WHERE line_cogs IS NOT NULL), 0)
                        / NULLIF(SUM(revenue), 0) AS cost_coverage,
                    MAX(order_date) AS last_order_date,
                    MIN(order_date) AS first_order_date,
                    ({today} - MAX(order_date)) AS recency{period_columns}
                FROM allocated
                GROUP BY buyer_id
            ),
            scored AS (
                SELECT
                    c.*,
                    lo.last_order_id,
                    lo.last_order_total,
                    lo.last_order_item_count,
                    lo.last_order_items,
                    b.full_name,
                    b.city,
                    regexp_replace(COALESCE(b.phone, ''), '[^0-9]', '', 'g') AS phone,
                    g.gender,
                    g.confidence AS gender_confidence,
                    {tier_case} AS tier_level
                FROM cust c
                JOIN {buyers} b ON b.id = c.buyer_id
                LEFT JOIN last_order_items lo ON lo.buyer_id = c.buyer_id
                -- LEFT, never JOIN: 1.4% of buyers carry NULL because the
                -- classifier refused, and an inner join would drop them from
                -- every audience — including the ones that do not filter on
                -- gender at all.
                LEFT JOIN {buyer_gender} g ON g.buyer_id = c.buyer_id
                -- The widest window of any group. A narrower group carries
                -- its own window inside its flag below, so no group is cut
                -- short by another's.
                WHERE c.recency <= ?
            ),
            rejected_numbers AS (
                -- Numbers the gateway rejected in {rejected_after} or more
                -- campaigns (SMS_REJECTED_STATUSES), one row a number. Joined
                -- below, not asked with NOT EXISTS: PostgreSQL cannot turn an
                -- EXISTS over a GROUP BY into an anti-join, and ran the count
                -- once per customer — 4.2 s for every buyer on production
                -- against 1.6 s without the rule; the join hashes it once.
                SELECT phone AS rejected_phone
                FROM {sms_campaign_members}
                WHERE delivery_status IN ({rejected_statuses})
                GROUP BY phone
                HAVING COUNT(DISTINCT campaign) >= {rejected_after}
            ),
            flagged AS (
                -- Each eligibility rule as its own column rather than a WHERE
                -- clause, so the same pass can both filter and report how many
                -- customers each rule removed. One `in_group_N` per audience
                -- group: the group's own conditions, ANDed.
                SELECT
                    *,
                    {arm_expr} AS tier,
                    {ok_tier_expr} AS ok_tier,
                    {group_flags},
                    length(phone) = 12 AND phone LIKE '380%' AS ok_phone,
                    -- Opted out stays out. Matched on buyer AND on phone, because
                    -- the same number can reach us under a second buyer record.
                    NOT EXISTS (
                        SELECT 1 FROM {marketing_optouts} o
                        WHERE o.channel = 'sms'
                          AND (o.buyer_id = scored.buyer_id OR o.phone = scored.phone)
                    ) AS ok_subscribed,
                    -- A number the gateway refused in two campaigns: not a
                    -- person's opt-out, so not counted as one.
                    rejected_numbers.rejected_phone IS NULL AS ok_reachable
                FROM scored
                LEFT JOIN rejected_numbers ON rejected_numbers.rejected_phone = scored.phone
            ),
            matched AS (
                -- In the audience if in ANY group. Every rule after this one —
                -- level, phone, opt-out, one SMS per phone — runs on the union,
                -- so somebody in two groups is still one recipient.
                SELECT *, {any_group} AS ok_filters
                FROM flagged
            ),
            eligible AS (
                -- One SMS per phone number: shared numbers across buyer records
                -- would otherwise be messaged twice. `group_mask` is the
                -- number's, not the winning buyer's: one bit per group that
                -- reaches it through any of its buyers, so each group counts
                -- the phones it would reach on its own.
                SELECT * FROM (
                    SELECT f.*,
                           ROW_NUMBER() OVER (
                               PARTITION BY phone ORDER BY {ltv_column} DESC, buyer_id
                           ) AS phone_rn,
                           {group_mask} AS group_mask
                    FROM matched f
                    WHERE ok_filters AND ok_tier AND ok_phone AND ok_subscribed
                      AND ok_reachable
                ) deduped
                WHERE phone_rn = 1
            ),{exclusion_ctes}
            selected AS (
                -- Tier filter applies after de-duplication so asking for a
                -- subset cannot change which buyer wins a shared phone number.
                SELECT * FROM {selected_from}
                {tier_subset}
            ),
            funnel AS (
                -- The selection, stage by stage. Counted in the order the rules
                -- are applied above, so each figure is "still in after this rule".
                SELECT
                    (SELECT COUNT(*) FROM cust) AS f_customers,
                    COUNT(*) AS f_in_window,
                    COUNT(*) FILTER (WHERE ok_filters) AS f_filtered,
                    COUNT(*) FILTER (WHERE ok_filters AND ok_tier) AS f_tiered,
                    COUNT(*) FILTER (WHERE ok_filters AND ok_tier AND ok_phone) AS f_phone,
                    COUNT(*) FILTER (WHERE ok_filters AND ok_tier AND ok_phone AND ok_subscribed)
                        AS f_subscribed,
                    COUNT(*) FILTER (WHERE ok_filters AND ok_tier AND ok_phone AND ok_subscribed
                                       AND ok_reachable) AS f_reachable,
                    (SELECT COUNT(*) FROM eligible) AS f_eligible{group_funnel}{exclusion_funnel}
                FROM matched
            )
            SELECT
                buyer_id, full_name, phone, city, tier, orders,
                ROUND(({ltv_column})::numeric, 2) AS ltv,
                ROUND(({ltv_column} / orders)::numeric, 2) AS aov,
                ROUND((revenue_ltv)::numeric, 2) AS revenue_ltv,
                ROUND((margin_ltv)::numeric, 2) AS margin_ltv,
                ROUND((100.0 * margin_ltv / NULLIF(revenue_ltv, 0))::numeric, 1) AS margin_pct,
                ROUND((100.0 * COALESCE(cost_coverage, 0))::numeric, 1) AS cost_coverage,
                recency, last_order_date, first_order_date,
                last_order_id,
                ROUND((last_order_total)::numeric, 2) AS last_order_total,
                last_order_item_count,
                CASE WHEN last_order_item_count > 3
                     THEN last_order_items || ' +' || (last_order_item_count - 3) || ' ещё'
                     ELSE last_order_items END AS last_order_items,
                f_customers, f_in_window, f_filtered, f_tiered, f_phone,
                f_subscribed, f_eligible,
                -- Which groups reach this recipient's number, one bit each,
                -- so the caller can count each group's share of the union.
                group_mask,
                -- After the pre-groups projection, which a test holds by
                -- position: the numbers the gateway keeps rejecting.
                f_reachable{group_funnel_columns}{exclusion_columns}
            -- RIGHT JOIN, not CROSS: when nothing survives the filters the
            -- funnel is the only thing left to explain why, so its single row
            -- has to come back regardless.
            FROM selected RIGHT JOIN funnel ON TRUE
            ORDER BY tier, ltv DESC, buyer_id
            """


# ─── Exclusions: the numbers an audience leaves out ─────────────────────────
#
# "Except whoever bought in the last seven days", "except whoever got an SMS in
# the last three" — the owner's request of 2026-11-30. A rule names a set of
# phone numbers by their last nine digits, the key the follow-up and the
# campaign results match people on, and a number in any rule's set gets no
# SMS: it is in neither the target arm nor the control.
#
# Applied to the numbers the one-SMS-per-phone dedupe left, never to the
# buyers before it. The dedupe gives each number one record, and the arm is a
# hash of that record's buyer (`core/sms_holdout.py`). A per-buyer flag before
# the dedupe would hand a number whose winning record matched to a sibling
# record instead — another buyer, another hash, possibly another arm, so the
# control would move. After it, every number that stays keeps the record, and
# the arm, it had without exclusions.
#
# Rendered only when a rule is given. Without one every hole these fill is
# empty, `selected` reads `eligible` as it did, and the body is byte for byte
# the one before exclusions existed.
_SMS_BUYER_NUMBERS = """
            buyer_numbers AS (
                -- Every buyer record's number by its last nine digits: a
                -- record whose phone lacks the 380, or carries spaces and
                -- brackets, names the same number. Fewer than nine digits
                -- names none.
                SELECT id AS buyer_id, right(digits, 9) AS number
                FROM (
                    SELECT id, regexp_replace(COALESCE(phone, ''), '[^0-9]', '', 'g') AS digits
                    FROM {buyers}
                ) phones
                WHERE length(digits) >= 9
            ),"""

_SMS_EXCLUDED_BY_PURCHASE = """
            excluded_{n} AS (
                -- Exclusion {n}: the numbers with a purchase it names, under
                -- any of their records. Every sales type, on a source that
                -- counts as revenue, never a return or a cancellation — the
                -- follow-up's rule for a purchase — and the period and what
                -- was bought are one order line's.
                SELECT DISTINCT bn.number
                FROM {order_lines} xl
                JOIN buyer_numbers bn ON bn.buyer_id = xl.buyer_id
                WHERE NOT xl.is_return
                  AND xl.is_active_source
                  AND {predicate}
            ),"""

_SMS_EXCLUDED_BY_MESSAGE = """
            excluded_{n} AS (
                -- Exclusion {n}: the numbers a sent campaign's message
                -- reached — its target arm, where the gateway took the
                -- message (it gave an id, or a repair recorded it accepted).
                -- A control was never messaged, so it never counts.
                SELECT DISTINCT right(m.phone, 9) AS number
                FROM {sms_campaign_members} m
                JOIN {sms_campaigns} c ON c.campaign = m.campaign
                WHERE c.sent_at IS NOT NULL
                  AND m.assignment = 'target'
                  AND (m.message_id IS NOT NULL OR m.delivery_status = 'Accepted')
                  AND length(m.phone) >= 9
                  AND {predicate}
            ),"""

_SMS_SCREENED = """
            screened AS (
                -- The exclusions, on the numbers the dedupe left: one bit per
                -- rule that names the number. Each number keeps the record
                -- that won it, so whoever stays is in the arm they were in
                -- without exclusions, and a number a rule names leaves whole.
                SELECT e.*,
                       {mask} AS excluded_mask
                FROM eligible e{joins}
            ),"""

# The kinds of exclusion the body can render, and the template of each.
_SMS_EXCLUSION_TEMPLATES = {
    "bought": _SMS_EXCLUDED_BY_PURCHASE,
    "sms": _SMS_EXCLUDED_BY_MESSAGE,
}


def _sms_exclusion_holes(dialect: Dialect, exclusions: Sequence[Tuple[str, str]]) -> dict:
    """What the exclusions put into the audience body's holes.

    Empty strings and `eligible` without a rule, so the body renders as it
    did before exclusions. Each rule is `(kind, predicate)`: the kind picks
    the set it names (`_SMS_EXCLUSION_TEMPLATES`), the predicate narrows it —
    over the order line `xl` for a purchase, over the member `m` and its
    campaign `c` for a message — and carries only `?` placeholders, so the
    values bind in the order the rules are given.
    """
    if not exclusions:
        return dict(exclusion_ctes="", selected_from="eligible",
                    exclusion_funnel="", exclusion_columns="")
    ctes: List[str] = []
    if any(kind == "bought" for kind, _ in exclusions):
        ctes.append(_SMS_BUYER_NUMBERS.format(buyers=dialect.buyers))
    for n, (kind, predicate) in enumerate(exclusions, start=1):
        template = _SMS_EXCLUSION_TEMPLATES.get(kind)
        if template is None:
            raise ValueError(f"unknown exclusion kind {kind!r}")
        ctes.append(template.format(
            n=n, predicate=predicate,
            order_lines=dialect.order_lines,
            sms_campaign_members=dialect.sms_campaign_members,
            sms_campaigns=dialect.sms_campaigns,
        ))
    numbers = range(1, len(exclusions) + 1)
    ctes.append(_SMS_SCREENED.format(
        mask="\n                       + ".join(
            f"CASE WHEN x{n}.number IS NULL THEN 0 ELSE {1 << (n - 1)} END"
            for n in numbers),
        joins="".join(
            f"\n                LEFT JOIN excluded_{n} x{n} ON x{n}.number = right(e.phone, 9)"
            for n in numbers),
    ))
    return dict(
        exclusion_ctes="".join(ctes),
        selected_from="screened",
        exclusion_funnel="".join(
            f",\n                    (SELECT COUNT(*) FROM excluded_{n}) AS f_excluded_{n}"
            for n in numbers),
        # The mask, then how many numbers each rule names in the whole base.
        exclusion_columns=", excluded_mask" + "".join(
            f", f_excluded_{n}" for n in numbers),
    )


def _sql_literals(values: Sequence[str]) -> str:
    """Constants of this module as SQL string literals — never user text."""
    for v in values:
        if not v.isalnum():
            raise ValueError(f"not a plain constant: {v!r}")
    return ", ".join(f"'{v}'" for v in values)


def sms_segments_select(
    dialect: Dialect,
    *,
    ltv_column: str,
    sales_type_filter: str,
    tier_case: str,
    arm_expr: str,
    ok_tier_expr: str,
    group_predicates: Sequence[str],
    tier_subset: str,
    period_columns: Sequence[str] = (),
    exclusions: Sequence[Tuple[str, str]] = (),
) -> str:
    """The SMS audience query, rendered for one engine.

    Everything but `dialect` is a fragment the caller built from validated
    input — the level thresholds, the arm expression, the audience predicates.
    None of them carries user text: values travel as bound parameters, which is
    why the placeholders stay `?` here and are renumbered per driver.

    `group_predicates` is one boolean per audience group, over a row of
    `scored`; a customer is in the audience if any of them holds. One group
    is what the audience was before groups existed, and renders to the same
    selection. `period_columns` are extra aggregates for `cust` — each a full
    `expr AS name` — that a group's predicate can read, such as the number of
    orders inside a period.

    The names derived from the groups — `in_group_N`, the funnel's
    `f_group_N`, the bit each group sets in a phone's `group_mask` — are made
    here and nowhere else, so the caller cannot render a flag the projection
    does not read.

    `exclusions` are the audience's exclusion rules, each `(kind, predicate)`
    (`_sms_exclusion_holes`). With any, the rows come back with their number's
    `excluded_mask` — one bit per rule that names it — after the group
    counts, followed by one `f_excluded_N` per rule, the numbers it names in
    the whole base; the excluded rows are still returned, so the caller can
    say what each rule removed. Their parameters bind after the groups' and
    before the level subset's. Without any, the text is the one before
    exclusions existed.
    """
    if not group_predicates:
        raise ValueError("an audience needs at least one group")
    flags = [f"in_group_{n}" for n in range(1, len(group_predicates) + 1)]
    return _SMS_SEGMENTS_BODY.format(
        **_sms_exclusion_holes(dialect, exclusions),
        today=TODAY_IN_KYIV,
        order_lines=dialect.order_lines,
        offer_stocks=dialect.offer_stocks,
        buyers=dialect.buyers,
        marketing_optouts=dialect.marketing_optouts,
        sms_campaign_members=dialect.sms_campaign_members,
        rejected_statuses=_sql_literals(SMS_REJECTED_STATUSES),
        rejected_after=int(SMS_UNREACHABLE_AFTER_CAMPAIGNS),
        buyer_gender=dialect.buyer_gender,
        ltv_column=ltv_column,
        sales_type_filter=sales_type_filter,
        tier_case=tier_case,
        arm_expr=arm_expr,
        ok_tier_expr=ok_tier_expr,
        tier_subset=tier_subset,
        period_columns="".join(f",\n                    {c}" for c in period_columns),
        group_flags=",\n                    ".join(
            f"{predicate} AS {flag}" for predicate, flag in zip(group_predicates, flags)
        ),
        any_group="(" + " OR ".join(flags) + ")",
        group_mask=" + ".join(
            f"MAX(CASE WHEN {flag} THEN {1 << i} ELSE 0 END) OVER (PARTITION BY phone)"
            for i, flag in enumerate(flags)
        ),
        group_funnel="".join(
            f",\n                    COUNT(*) FILTER (WHERE {flag}) AS f_group_{n}"
            for n, flag in enumerate(flags, start=1)
        ),
        group_funnel_columns="".join(
            f", f_group_{n}" for n in range(1, len(flags) + 1)
        ),
    )


# ─── The customer-analytics bodies, DuckDB and ClickHouse ───────────────────
#
# A second, smaller dialect, and the smallness is the point. The `Dialect`
# above carries eight table names because the Silver projection and the SMS
# audience touch eight tables; the cohort queries touch exactly one, and a
# ClickHouse rendering has no answer for `bronze.buyers` or
# `app.marketing_optouts` — those stores do not exist there and never will.
# Reusing the big dialect would mean inventing names for tables the engine
# cannot be asked about.
#
# `today` is a hole for **two** reasons, and the second was found the hard way.
#
# Syntax first: `CURRENT_DATE` has no spelling all three engines accept —
# measured, not assumed.
#
#     bare CURRENT_DATE     DuckDB ok   PostgreSQL ok   ClickHouse rejects
#     CURRENT_DATE()        DuckDB ok   PostgreSQL rejects   ClickHouse ok
#
# PostgreSQL treats it as a reserved keyword and refuses the parentheses;
# ClickHouse has no bare keyword and refuses their absence.
#
# **And meaning second: neither keyword names the same day on both engines.**
# The `keycrm-web` container runs `TZ=Europe/Kyiv`, so DuckDB's day is Kyiv's;
# `ks-clickhouse` answers in UTC. Measured 2026-08-31. Between 21:00 and
# midnight UTC the two are on different dates, which moved `days_since_last` in
# the at-risk query by a day for three hours every night, and — because the
# cohort windows are month-truncated — moved four cohort windows by a whole
# *month* during the last three hours of a month. `KS_READ_COHORTS=clickhouse`
# had been live for a day when this was found.
#
# A differential test could not have caught it: under the gate both engines sit
# in one timezone and are wrong together. It was found by asking the two
# production containers what day it was, while porting `/inventory`.
#
# So both renderings now name the timezone rather than inheriting one, and the
# hole stays only because the *spelling* still differs. Verified by execution
# on ClickHouse 24.8.14.39 — production's version — that `toTimeZone` survives
# `DATE_TRUNC`, `DATEDIFF` and `- INTERVAL n month` unchanged.
@dataclass(frozen=True)
class AnalyticsDialect:
    """Where the order facts live for one engine, and how it says "today"."""

    name: str
    silver_orders: str
    today: str


# DuckDB's analytics dialect stood here until step 14's S14-07, when the
# cohorts stopped falling back to DuckDB (`CustomersMixin._analytics_rows`
# asks ClickHouse alone): `name="duckdb", silver_orders="silver_orders",
# today=TODAY_IN_KYIV`.

CLICKHOUSE_ANALYTICS = AnalyticsDialect(
    # The Rust worker ships Silver under the same name Postgres uses.
    name="clickhouse", silver_orders="silver.orders",
    today=f"toDate(toTimeZone(now(), '{DISPLAY_TIMEZONE}'))",
)


# WHO IS IN A COHORT, AND WHAT COUNTS INSIDE IT (owner's decision O5,
# 2026-11-11). A buyer's cohort — whether they are in one, and which month —
# is read from every non-return order of the sales type on any source. On
# sources this follows Silver's first-order rule (`core/warehouse_sql.py`,
# `silver_recompute_ctes`): a purchase on a retired channel is still a
# purchase, so a buyer whose first order was on Opencart belongs to that
# order's month and is never "acquired" by a later Instagram order. On sales
# types it does not: Silver reads every sales type, a cohort only the one
# asked for, so a retail cohort takes in a buyer whose first order was
# internal, b2b or at the exhibition (see "First purchase" in CLAUDE.md). What is
# measured inside the cohort — the months a buyer was active in, the revenue,
# the order counts, the recency and the second purchase — reads active
# sources only (`is_active_source`, `REVENUE_SOURCE_IDS`), as Gold, the SMS
# audience and customer insights do. Until O5 the five bodies counted
# Opencart's orders and money as well; the default 12-month view held none,
# the 24-month view's cohorts of November and December 2024 did.
#
# The company's own legal entity is in no cohort (the owner's decision of
# 2026-11-14): a sale to ourselves is revenue nowhere, and the buyer it names
# is no customer. Its orders are out of every measure already, through
# `is_active_source`; the membership, which reads every source, leaves the
# entity out by `core.duckdb_constants.not_own_entity`, or it would stand in
# its b2b and internal cohorts, never retained, one more in every size.
#
# Everything else in this body was run on DuckDB 1.5.5 and ClickHouse
# 24.8.14.39 against the same rows: `DATE_TRUNC`, `DATEDIFF`, `median`,
# `FILTER (WHERE …)`, CTEs, `COUNT(DISTINCT …)` and `ROUND` all agree, and
# `substring(CAST(x AS VARCHAR), 1, 7)` returns the same month label on both —
# which is why it stands where DuckDB's own `strftime` used to.
_COHORT_RETENTION_BODY = """
            WITH customer_cohorts AS (
                -- Each customer's first order month is their cohort.
                SELECT
                    o.buyer_id,
                    DATE_TRUNC('month', MIN(o.order_date)) AS cohort_month
                FROM {silver_orders} o
                WHERE o.buyer_id IS NOT NULL
                  AND NOT o.is_return
                  AND {not_own_entity}
                  {sales_type_filter}
                GROUP BY o.buyer_id
            ),
            customer_orders AS (
                SELECT DISTINCT
                    o.buyer_id,
                    c.cohort_month,
                    DATEDIFF('month', c.cohort_month,
                             DATE_TRUNC('month', o.order_date)) AS months_since
                FROM {silver_orders} o
                JOIN customer_cohorts c ON o.buyer_id = c.buyer_id
                WHERE NOT o.is_return
                  AND o.is_active_source
                  {sales_type_filter}
            ),
            cohort_sizes AS (
                SELECT cohort_month, COUNT(DISTINCT buyer_id) AS size
                FROM customer_cohorts
                GROUP BY cohort_month
            ),
            retention_data AS (
                SELECT
                    r.cohort_month,
                    r.months_since,
                    COUNT(DISTINCT r.buyer_id) AS retained_customers
                FROM customer_orders r
                WHERE r.months_since <= ?
                GROUP BY r.cohort_month, r.months_since
            )
            SELECT
                substring(CAST(r.cohort_month AS VARCHAR), 1, 7) AS cohort,
                s.size AS cohort_size,
                r.months_since AS month_number,
                r.retained_customers,
                ROUND(100.0 * r.retained_customers / s.size, 1) AS retention_pct
            FROM retention_data r
            JOIN cohort_sizes s ON r.cohort_month = s.cohort_month
            WHERE r.cohort_month
                  >= DATE_TRUNC('month', {today}) - INTERVAL '{months_back} months'
            ORDER BY r.cohort_month DESC, r.months_since
"""


def cohort_retention_select(
    dialect: AnalyticsDialect, *, sales_type_filter: str, months_back: int,
) -> str:
    """The retention matrix, rendered for one engine.

    `months_back` is interpolated rather than bound because an interval cannot
    be parameterised in either engine; it is an int by construction and never
    user text. The retention horizon *is* bound, as the single `?`.
    """
    return _COHORT_RETENTION_BODY.format(
        silver_orders=dialect.silver_orders,
        today=dialect.today,
        sales_type_filter=sales_type_filter,
        months_back=int(months_back),
        not_own_entity=not_own_entity("o"),
    )


# ─── The other four analytics bodies ────────────────────────────────────────
#
# Same two holes as the retention body, same reason, and the same six
# constructs verified on DuckDB 1.5.5 and ClickHouse 24.8.14.39.

_ENHANCED_COHORT_RETENTION_SELECT_BODY = """            WITH customer_first_order AS (
                -- Get each customer's first order month (cohort)
                SELECT
                    o.buyer_id,
                    DATE_TRUNC('month', MIN(o.order_date)) AS cohort_month
                FROM {silver_orders} o
                WHERE o.buyer_id IS NOT NULL
                  AND NOT o.is_return
                  AND {not_own_entity}
                  {sales_type_filter}
                GROUP BY o.buyer_id
            ),
            customer_cohorts AS (
                -- Add first month revenue per customer. The sales-type filter
                -- belongs in the ON as in the other two CTEs: without it the
                -- M0 denominator counted a retail cohort's b2b orders too and
                -- every revenue retention read low (L2-04).
                SELECT
                    c.buyer_id,
                    c.cohort_month,
                    COALESCE(SUM(o.grand_total), 0) AS first_month_revenue
                FROM customer_first_order c
                LEFT JOIN {silver_orders} o ON c.buyer_id = o.buyer_id
                    AND DATE_TRUNC('month', o.order_date) = c.cohort_month
                    AND NOT o.is_return
                    AND o.is_active_source
                    {sales_type_filter}
                GROUP BY c.buyer_id, c.cohort_month
            ),
            customer_orders AS (
                -- Get all order months per customer with revenue
                SELECT
                    o.buyer_id,
                    c.cohort_month,
                    DATEDIFF('month', c.cohort_month, DATE_TRUNC('month', o.order_date)) AS months_since,
                    o.grand_total AS revenue
                FROM {silver_orders} o
                JOIN customer_cohorts c ON o.buyer_id = c.buyer_id
                WHERE NOT o.is_return
                  AND o.is_active_source
                  {sales_type_filter}
            ),
            cohort_sizes AS (
                SELECT
                    cohort_month,
                    COUNT(DISTINCT buyer_id) AS size,
                    SUM(first_month_revenue) AS m0_revenue
                FROM customer_cohorts
                GROUP BY cohort_month
            ),
            retention_data AS (
                SELECT
                    r.cohort_month,
                    r.months_since,
                    COUNT(DISTINCT r.buyer_id) AS retained_customers,
                    SUM(r.revenue) AS period_revenue
                FROM customer_orders r
                WHERE r.months_since <= ?
                GROUP BY r.cohort_month, r.months_since
            )
            SELECT
                substring(CAST(r.cohort_month AS VARCHAR), 1, 7) as cohort,
                s.size as cohort_size,
                s.m0_revenue,
                r.months_since as month_number,
                r.retained_customers,
                ROUND(100.0 * r.retained_customers / s.size, 1) as retention_pct,
                r.period_revenue,
                ROUND(100.0 * r.period_revenue / NULLIF(s.m0_revenue, 0), 1) as revenue_retention_pct
            FROM retention_data r
            JOIN cohort_sizes s ON r.cohort_month = s.cohort_month
            WHERE r.cohort_month >= DATE_TRUNC('month', {today}) - INTERVAL '{months_back} months'
            ORDER BY r.cohort_month DESC, r.months_since
"""


def enhanced_cohort_retention_select(
    dialect: AnalyticsDialect, *, sales_type_filter: str, months_back: int,
) -> str:
    """The retention matrix with revenue and order counts per cell.

    `months_back` is interpolated because an interval cannot be bound in
    either engine; it is an int by construction and never user text.
    """
    return _ENHANCED_COHORT_RETENTION_SELECT_BODY.format(
        silver_orders=dialect.silver_orders,
        today=dialect.today,
        sales_type_filter=sales_type_filter,
        months_back=int(months_back),
        not_own_entity=not_own_entity("o"),
    )

_DAYS_TO_SECOND_PURCHASE_SELECT_BODY = """            WITH customer_orders_ranked AS (
                SELECT
                    o.buyer_id,
                    o.order_date,
                    o.is_active_source,
                    ROW_NUMBER() OVER (PARTITION BY o.buyer_id ORDER BY o.order_date) AS order_num
                FROM {silver_orders} o
                WHERE o.buyer_id IS NOT NULL
                  AND NOT o.is_return
                  AND {not_own_entity}
                  {sales_type_filter}
            ),
            second_purchase AS (
                -- The first purchase is the buyer's start, on any source; the
                -- second is their next order on an active one (O5).
                SELECT
                    c1.buyer_id,
                    DATEDIFF('day', c1.order_date, MIN(c2.order_date)) AS days_to_second
                FROM customer_orders_ranked c1
                JOIN customer_orders_ranked c2
                    ON c1.buyer_id = c2.buyer_id
                    AND c1.order_num = 1
                    AND c2.order_num > 1
                WHERE c1.order_date >= {today} - INTERVAL '{months_back} months'
                  AND c2.is_active_source
                GROUP BY c1.buyer_id, c1.order_date
            ),
            bucketed AS (
                SELECT
                    days_to_second,
                    CASE
                        WHEN days_to_second <= 30 THEN '0-30'
                        WHEN days_to_second <= 60 THEN '31-60'
                        WHEN days_to_second <= 90 THEN '61-90'
                        WHEN days_to_second <= 120 THEN '91-120'
                        WHEN days_to_second <= 180 THEN '121-180'
                        ELSE '180+'
                    END AS bucket,
                    CASE
                        WHEN days_to_second <= 30 THEN 1
                        WHEN days_to_second <= 60 THEN 2
                        WHEN days_to_second <= 90 THEN 3
                        WHEN days_to_second <= 120 THEN 4
                        WHEN days_to_second <= 180 THEN 5
                        ELSE 6
                    END AS bucket_order
                FROM second_purchase
            ),
            global_stats AS (
                SELECT
                    median(days_to_second) AS median_days,
                    AVG(days_to_second) AS avg_days,
                    COUNT(*) AS total_count
                FROM second_purchase
            )
            SELECT
                b.bucket,
                COUNT(*) AS customers,
                ROUND(AVG(b.days_to_second), 1) AS avg_days,
                (SELECT median_days FROM global_stats) AS median_days,
                (SELECT avg_days FROM global_stats) AS avg_days_overall,
                (SELECT total_count FROM global_stats) AS total_count
            FROM bucketed b
            GROUP BY b.bucket, b.bucket_order
            ORDER BY b.bucket_order
"""


def days_to_second_purchase_select(
    dialect: AnalyticsDialect, *, sales_type_filter: str, months_back: int,
) -> str:
    """How long the second purchase takes, bucketed, with the median.

    `months_back` is interpolated because an interval cannot be bound in
    either engine; it is an int by construction and never user text.
    """
    return _DAYS_TO_SECOND_PURCHASE_SELECT_BODY.format(
        silver_orders=dialect.silver_orders,
        today=dialect.today,
        sales_type_filter=sales_type_filter,
        months_back=int(months_back),
        not_own_entity=not_own_entity("o"),
    )

_COHORT_LTV_SELECT_BODY = """            WITH customer_cohorts AS (
                SELECT
                    o.buyer_id,
                    DATE_TRUNC('month', MIN(o.order_date)) AS cohort_month
                FROM {silver_orders} o
                WHERE o.buyer_id IS NOT NULL
                  AND NOT o.is_return
                  AND {not_own_entity}
                  {sales_type_filter}
                GROUP BY o.buyer_id
            ),
            customer_revenue AS (
                SELECT
                    o.buyer_id,
                    c.cohort_month,
                    DATEDIFF('month', c.cohort_month, DATE_TRUNC('month', o.order_date)) AS months_since,
                    SUM(o.grand_total) AS revenue
                FROM {silver_orders} o
                JOIN customer_cohorts c ON o.buyer_id = c.buyer_id
                WHERE NOT o.is_return
                  AND o.is_active_source
                  {sales_type_filter}
                GROUP BY o.buyer_id, c.cohort_month, DATEDIFF('month', c.cohort_month, DATE_TRUNC('month', o.order_date))
            ),
            cohort_monthly AS (
                SELECT
                    cohort_month,
                    months_since,
                    SUM(revenue) AS total_revenue,
                    COUNT(DISTINCT buyer_id) AS active_customers
                FROM customer_revenue
                WHERE months_since <= ?
                GROUP BY cohort_month, months_since
            ),
            cohort_sizes AS (
                SELECT cohort_month, COUNT(DISTINCT buyer_id) AS cohort_size
                FROM customer_cohorts
                GROUP BY cohort_month
            )
            SELECT
                substring(CAST(cm.cohort_month AS VARCHAR), 1, 7) AS cohort,
                cs.cohort_size,
                cm.months_since,
                cm.total_revenue,
                cm.active_customers
            FROM cohort_monthly cm
            JOIN cohort_sizes cs ON cm.cohort_month = cs.cohort_month
            WHERE cm.cohort_month >= DATE_TRUNC('month', {today}) - INTERVAL '{months_back} months'
            ORDER BY cm.cohort_month DESC, cm.months_since
"""


def cohort_ltv_select(
    dialect: AnalyticsDialect, *, sales_type_filter: str, months_back: int,
) -> str:
    """Cumulative lifetime value per cohort month.

    `months_back` is interpolated because an interval cannot be bound in
    either engine; it is an int by construction and never user text.
    """
    return _COHORT_LTV_SELECT_BODY.format(
        silver_orders=dialect.silver_orders,
        today=dialect.today,
        sales_type_filter=sales_type_filter,
        months_back=int(months_back),
        not_own_entity=not_own_entity("o"),
    )

_AT_RISK_CUSTOMERS_SELECT_BODY = """            WITH customer_activity AS (
                SELECT
                    o.buyer_id,
                    DATE_TRUNC('month', MIN(o.order_date)) AS cohort_month,
                    -- The cohort month reads every order; the activity reads
                    -- active sources only (O5). A buyer with none has no
                    -- recency, and is neither at risk nor churned.
                    MAX(CASE WHEN o.is_active_source THEN o.order_date END) AS last_order_date,
                    DATEDIFF('day', MAX(CASE WHEN o.is_active_source THEN o.order_date END),
                             {today}) AS days_since_last,
                    COUNT(CASE WHEN o.is_active_source THEN 1 END) AS total_orders,
                    COALESCE(SUM(CASE WHEN o.is_active_source THEN o.grand_total END), 0)
                        AS total_revenue
                FROM {silver_orders} o
                WHERE o.buyer_id IS NOT NULL
                  AND NOT o.is_return
                  AND {not_own_entity}
                  {sales_type_filter}
                GROUP BY o.buyer_id
            ),
            classified AS (
                -- One state per customer, so a cohort's count, its share, its
                -- money and its orders are about the same people. A customer
                -- with no recency is in neither.
                SELECT
                    cohort_month,
                    total_orders,
                    total_revenue,
                    CASE WHEN days_since_last > ? THEN 'lost'
                         WHEN days_since_last > ? THEN 'at_risk' END AS recency
                FROM customer_activity
                WHERE cohort_month
                      >= DATE_TRUNC('month', {today}) - INTERVAL '{months_back} months'
            )
            SELECT
                substring(CAST(cohort_month AS VARCHAR), 1, 7) AS cohort,
                COUNT(*) AS total_customers,
                -- `COUNT(*) FILTER (WHERE …)` rather than the CASE below is
                -- what this said, and ClickHouse 24.8 rejects that spelling
                -- when the aggregate reads a CTE: it parses the FILTER as a
                -- second argument and complains that COUNT takes one. The
                -- same expression against a subquery is accepted, which is
                -- why this needed executing rather than reading. The CASE
                -- form is plain SQL and means the same on all three engines.
                COUNT(CASE WHEN recency = 'at_risk' THEN 1 END) AS at_risk_count,
                ROUND(100.0 * COUNT(CASE WHEN recency = 'at_risk' THEN 1 END)
                      / COUNT(*), 1) AS at_risk_pct,
                SUM(CASE WHEN recency = 'at_risk' THEN total_revenue END)
                    AS at_risk_revenue,
                AVG(CASE WHEN recency = 'at_risk' THEN total_orders END)
                    AS avg_orders_at_risk,
                COUNT(CASE WHEN recency = 'lost' THEN 1 END) AS churned_count,
                ROUND(100.0 * COUNT(CASE WHEN recency = 'lost' THEN 1 END)
                      / COUNT(*), 1) AS churned_pct,
                SUM(CASE WHEN recency = 'lost' THEN total_revenue END)
                    AS churned_revenue
            FROM classified
            GROUP BY cohort_month
            ORDER BY cohort_month DESC
"""


def at_risk_customers_select(
    dialect: AnalyticsDialect, *, sales_type_filter: str, months_back: int,
) -> str:
    """Each cohort's customers by how long ago they last bought: at risk past
    the threshold, lost past the churn one. Binds the two in the order the
    CASE reads them, the churn threshold first.

    Until 2026-12-25 only the count was the people between the two; the share,
    the money and the average orders beside it were everybody's past the
    first, the lost included.

    `months_back` is interpolated because an interval cannot be bound in
    either engine; it is an int by construction and never user text.
    """
    return _AT_RISK_CUSTOMERS_SELECT_BODY.format(
        silver_orders=dialect.silver_orders,
        today=dialect.today,
        sales_type_filter=sales_type_filter,
        months_back=int(months_back),
        not_own_entity=not_own_entity("o"),
    )


# ─── What each body returns, once ───────────────────────────────────────────
#
# The column types live beside the body they describe, because they *are* part
# of it: ClickHouse answers in TabSeparated and hands every value back as text,
# so the reader needs this list to give the caller the shapes DuckDB would have
# returned. Keeping them here rather than at the call site is not tidiness —
# they were briefly in two places, the repository's copy said seven columns
# where the enhanced matrix has eight and six where the at-risk projection has
# seven, and the differential test could not see it because it carried a third
# copy of its own.
COHORT_RETENTION_TYPES: Tuple[str, ...] = (
    "text",   # cohort, 'YYYY-MM'
    "int",    # cohort_size
    "int",    # month_number
    "int",    # retained_customers
    "float",  # retention_pct
)

ENHANCED_RETENTION_TYPES: Tuple[str, ...] = (
    "text", "int", "float", "int", "int", "float", "float", "float",
)

DAYS_TO_SECOND_TYPES: Tuple[str, ...] = (
    "text",   # bucket label
    "int",    # customers
    "float",  # avg_days
    "float",  # median_days
    "float",  # avg_days_overall
    "int",    # total_count
)

COHORT_LTV_TYPES: Tuple[str, ...] = (
    "text",   # cohort
    "int",    # cohort_size
    "int",    # months_since
    "float",  # total_revenue
    "int",    # active_customers
)

AT_RISK_TYPES: Tuple[str, ...] = (
    "text",   # cohort
    "int",    # total_customers
    "int",    # at_risk_count
    "float",  # at_risk_pct
    "float",  # at_risk_revenue — NULL until a cohort has anyone at risk
    "float",  # avg_orders_at_risk — likewise
    "int",    # churned_count
    "float",  # churned_pct
    "float",  # churned_revenue — NULL until a cohort has lost anyone
)


# ─── The inventory analytics layer, one body for two engines ────────────────
#
# The `/inventory` tab reads no table directly. It reads eleven views, rooted
# on `v_sku_analysis`, and eight repository methods are their only consumers.
# Moving the tab to Postgres therefore means moving the views, and charter
# rule 1 applies here exactly as it did to the Silver projection and the SMS
# audience: one body, the table names the only difference.
#
# WHAT HAD TO CHANGE, AND WHY IT IS NOT A REWRITE
#
# Four of the eleven read `gold_daily_products`, which exists in DuckDB and has
# no Postgres counterpart. The reconnaissance that opened this work recorded
# the tab's sources as two tables, both already mirrored; that was wrong, and
# seven of the eight methods depend on the table it missed.
#
# Deriving `gold.daily_products` in Postgres was the obvious repair and is the
# wrong size. The views ask that 89,466-row table for one narrow thing: per
# `product_id`, over 30 and 90 days, quantity and revenue. The order-lines
# level already carries it in both engines, so the six subqueries read
# `{order_lines}` and re-apply Gold's own predicate (`NOT is_return AND
# is_active_source`) — which is what Gold applied when it materialised those
# rows in the first place.
#
# **The numbers do not move, and that is measured rather than argued.** On the
# production backup, the rollup from the line level and the rollup from
# `gold_daily_products` agree on every product in both windows:
#
#     30d   0 differing on quantity, 0 on revenue, 0 on order_count
#     90d   0 differing on quantity, 0 on revenue, 5 on order_count (max 9)
#
# Quantity and revenue are exact because nothing rounds on either path:
# `price_sold` is DECIMAL(12,2) and `quantity` is an integer, so the products
# and their sums stay exact at two decimal places in both engines.
#
# `order_count` is the one measure that differs, it differs by construction,
# and **nothing reads it**. Gold stores `COUNT(DISTINCT order_id)` per
# (date, sales_type, source_id, product) cell and the view sums those cells,
# so an order carrying two lines of the same product under different sold-names
# is counted twice on that day. `COUNT(DISTINCT order_id)` over the window is
# the answer that was wanted. It surfaces as `orders_30d` on
# `v_sku_sell_through`, and a search of the repository finds no consumer — not
# a method, not a route, not the frontend.
#
# WHY A NAMESPACE HOLE AND NOT ELEVEN NAME HOLES
#
# The views reference each other, so their own names need a hole too. One
# prefix hole (`{views}` → `` in DuckDB, `gold.` in Postgres) keeps the count
# at one instead of eleven, and keeps the test that undoes every substitution
# able to prove there is no twelfth divergence.
#
# WHY SCHEMA `gold` IN POSTGRES
#
# This is a derived reading layer over Silver and the replicated stock tables —
# the same kind of thing `gold.daily_revenue` is. `app` is where what nothing
# can decide again lives, and none of these eleven holds a fact: drop them all
# and one migration puts them back.
#
# ONE DIVISION, NOT TWO — AND THIS IS NOT TIDINESS
#
# `available / (qty_sold_90d / 90.0)` divides twice, and the engines part
# company on the second one. Measured, on 40 units against 20 sold in 90 days,
# which is exactly 180 days of supply:
#
#     DuckDB      20 / 90.0 -> DOUBLE 0.2222222222222222
#                 40 / that -> 180.0                     -> not > 180 -> warm
#     PostgreSQL  20 / 90.0 -> NUMERIC 0.22222222222222222222 (truncated)
#                 40 / that -> 180.00000000000000000180    ->     > 180 -> cold
#
# A SKU sitting on a tier boundary was classified differently by the two
# engines, and that flows into `velocity_tier`, the NPV decision, the quadrant
# matrix and the brand scorecard's frozen share. `available * 90.0 / qty` is
# the same number with one division, and both engines then agree.
#
# It also corrects DuckDB. On the production backup the rewrite moves exactly
# two values, both `velocity_ratio_30_90`: 10 sold in 30 days against 16 in 90
# is 1.875 exactly, and the double division returned 1.8749999999999998, which
# rounded to 1.87 instead of 1.88.
#
# WHAT NOBODY READS. `v_inventory_summary`, `v_aging_buckets` and
# `v_abc_summary` aggregate every offer, the gift certificates among them, and
# since 2026-12-25 the tab counts the goods alone, over the per-offer views
# (`core.repositories.inventory.GOODS`). They stay because dropping them takes
# a revision; the next one that touches these views may.
#
# ORDER IS LOAD-BEARING. `v_sku_analysis` is the root; `v_sku_status` needs
# `v_category_velocity`; `v_sku_dead_stock_v2` needs `v_abc_classification`.
# They are created in the order below and no other.
_INVENTORY_VIEWS: tuple[tuple[str, str], ...] = (
    # ── Layer 3: analytics ──────────────────────────────────────────────
    # The root. Current SKU state with the calculated fields everything
    # downstream reads; the only view that touches the stock table directly.
    (
        "v_sku_analysis",
        """SELECT
    s.*,
    c.name as category_name,
    s.quantity - s.reserve as available,
    s.quantity * s.price as stock_value,
    (s.quantity - s.reserve) * s.price as available_value,
    {today} - s.last_sale_date as days_since_sale,
    {today} - s.first_seen_at as days_in_stock
FROM {sku_inventory_status} s
LEFT JOIN {categories} c ON s.category_id = c.id""",
    ),
    # Category velocity, which is what makes the dead-stock threshold
    # dynamic instead of one number for a catalogue selling both cosmetics
    # and appliances.
    (
        "v_category_velocity",
        """SELECT
    category_id,
    category_name,
    COUNT(*) as sample_size,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY days_since_sale) as p50,
    PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY days_since_sale) as p75,
    PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY days_since_sale) as p90,
    LEAST(GREATEST(
        PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY days_since_sale),
        90
    ), 365) as threshold_days
FROM {views}v_sku_analysis
WHERE last_sale_date IS NOT NULL AND quantity > 0
GROUP BY category_id, category_name
HAVING COUNT(*) >= 5""",
    ),
    # Dead stock and overstock classification. `days_of_supply` uses the
    # 90-day velocity rather than the 30-day one: more stable, and a single
    # promo week must not reclassify half the catalogue. The velocity reads
    # `is_active_source`, so since the owner's decision of 2026-11-14 it
    # leaves out goods sent to the company's own legal entity, which
    # `last_sale_date` (`_SKU_STATUS_REBUILD_BODY`) keeps; the body is frozen
    # in revisions 0014/0015, so counting them here again would take one.
    (
        "v_sku_status",
        """SELECT
    s.*,
    COALESCE(cv.threshold_days, 180) as threshold_days,
    CASE WHEN COALESCE(vel.qty_sold_90d, 0) > 0
         THEN ROUND((s.quantity - s.reserve) * 90.0 / vel.qty_sold_90d, 0)
         ELSE NULL
    END as days_of_supply,
    CASE
        WHEN s.last_sale_date IS NULL THEN 'never_sold'
        WHEN s.days_since_sale > COALESCE(cv.threshold_days, 180) THEN 'dead_stock'
        WHEN s.days_since_sale > COALESCE(cv.threshold_days, 180) * 0.7 THEN 'at_risk'
        WHEN COALESCE(vel.qty_sold_90d, 0) > 0
             AND ROUND((s.quantity - s.reserve) * 90.0 / vel.qty_sold_90d, 0) > 90
            THEN 'overstocked'
        ELSE 'healthy'
    END as status
FROM {views}v_sku_analysis s
LEFT JOIN {views}v_category_velocity cv ON s.category_id = cv.category_id
LEFT JOIN (
    SELECT product_id, SUM(quantity) as qty_sold_90d
    FROM {order_lines}
    WHERE NOT is_return AND is_active_source
      AND order_date >= {today} - INTERVAL '90 days'
    GROUP BY product_id
) vel ON s.product_id = vel.product_id
WHERE s.quantity > 0""",
    ),
    # Summary by status.
    (
        "v_inventory_summary",
        """SELECT
    status,
    COUNT(*) as sku_count,
    SUM(available) as total_units,
    SUM(available_value) as total_value,
    ROUND(100.0 * SUM(available_value) /
        NULLIF(SUM(SUM(available_value)) OVER (), 0), 1) as value_pct
FROM {views}v_sku_status
GROUP BY status""",
    ),
    # Aging buckets.
    (
        "v_aging_buckets",
        """SELECT
    CASE
        WHEN days_since_sale IS NULL THEN '6. Never sold'
        WHEN days_since_sale <= 30 THEN '1. 0-30 days'
        WHEN days_since_sale <= 90 THEN '2. 31-90 days'
        WHEN days_since_sale <= 180 THEN '3. 91-180 days'
        WHEN days_since_sale <= 365 THEN '4. 181-365 days'
        ELSE '5. 365+ days'
    END as bucket,
    COUNT(*) as sku_count,
    SUM(available) as units,
    SUM(available_value) as value
FROM {views}v_sku_analysis
WHERE quantity > 0
GROUP BY bucket
ORDER BY bucket""",
    ),
    # ── Layer 3b: turnover and ABC ──────────────────────────────────────
    # Per-SKU sell-through: inventory joined to what actually sold. Read the
    # sales side from the order-lines level, not from `gold_daily_products` —
    # see the note at the top of this section for why, and for the
    # measurement that says the numbers are the same.
    (
        "v_sku_sell_through",
        """SELECT
    s.offer_id,
    s.product_id,
    s.sku,
    s.name,
    s.brand,
    s.category_id,
    s.category_name,
    s.available,
    s.available_value,
    s.price,
    s.purchased_price,
    s.days_since_sale,
    s.days_in_stock,
    COALESCE(g30.qty_sold_30d, 0) as qty_sold_30d,
    COALESCE(g30.revenue_30d, 0) as revenue_30d,
    COALESCE(g30.orders_30d, 0) as orders_30d,
    COALESCE(g90.qty_sold_90d, 0) as qty_sold_90d,
    COALESCE(g90.revenue_90d, 0) as revenue_90d,
    CASE WHEN (COALESCE(g30.qty_sold_30d, 0) + s.available) > 0
         THEN ROUND(100.0 * COALESCE(g30.qty_sold_30d, 0) /
              (COALESCE(g30.qty_sold_30d, 0) + s.available), 1)
         ELSE 0
    END as sell_through_rate_30d,
    CASE WHEN COALESCE(g90.qty_sold_90d, 0) > 0
         THEN ROUND(s.available * 90.0 / g90.qty_sold_90d, 0)
         ELSE NULL
    END as days_of_supply,
    CASE WHEN COALESCE(g90.qty_sold_90d, 0) > 0
         THEN ROUND(g90.qty_sold_90d / 90.0, 2)
         ELSE 0
    END as avg_daily_sales
FROM {views}v_sku_analysis s
LEFT JOIN (
    SELECT product_id,
           SUM(quantity) as qty_sold_30d,
           SUM(quantity * price_sold) as revenue_30d,
           COUNT(DISTINCT order_id) as orders_30d
    FROM {order_lines}
    WHERE NOT is_return AND is_active_source
      AND order_date >= {today} - INTERVAL '30 days'
    GROUP BY product_id
) g30 ON s.product_id = g30.product_id
LEFT JOIN (
    SELECT product_id,
           SUM(quantity) as qty_sold_90d,
           SUM(quantity * price_sold) as revenue_90d
    FROM {order_lines}
    WHERE NOT is_return AND is_active_source
      AND order_date >= {today} - INTERVAL '90 days'
    GROUP BY product_id
) g90 ON s.product_id = g90.product_id
WHERE s.quantity > 0""",
    ),
    # ABC classification by cumulative revenue (Pareto).
    (
        "v_abc_classification",
        """WITH product_revenue AS (
    SELECT
        product_id,
        SUM(quantity * price_sold) as total_revenue,
        SUM(quantity) as total_qty_sold
    FROM {order_lines}
    WHERE NOT is_return AND is_active_source
      AND order_date >= {today} - INTERVAL '90 days'
    GROUP BY product_id
),
ranked AS (
    SELECT
        s.offer_id,
        s.product_id,
        s.sku,
        s.name,
        s.brand,
        s.category_name,
        s.available,
        s.available_value,
        s.price,
        COALESCE(pr.total_revenue, 0) as revenue_90d,
        COALESCE(pr.total_qty_sold, 0) as qty_sold_90d,
        SUM(COALESCE(pr.total_revenue, 0)) OVER () as grand_total_revenue,
        SUM(COALESCE(pr.total_revenue, 0)) OVER (
            ORDER BY COALESCE(pr.total_revenue, 0) DESC
            ROWS UNBOUNDED PRECEDING
        ) as cumulative_revenue
    FROM {views}v_sku_analysis s
    LEFT JOIN product_revenue pr ON s.product_id = pr.product_id
    WHERE s.quantity > 0
)
SELECT
    *,
    CASE WHEN grand_total_revenue > 0
         THEN ROUND(100.0 * cumulative_revenue / grand_total_revenue, 1)
         ELSE 0
    END as cumulative_pct,
    CASE
        WHEN grand_total_revenue > 0
             AND cumulative_revenue - COALESCE(revenue_90d, 0) < grand_total_revenue * 0.8
            THEN 'A'
        WHEN grand_total_revenue > 0
             AND cumulative_revenue - COALESCE(revenue_90d, 0) < grand_total_revenue * 0.95
            THEN 'B'
        ELSE 'C'
    END as abc_class
FROM ranked""",
    ),
    # ABC summary, aggregated per class.
    (
        "v_abc_summary",
        """SELECT
    abc_class,
    COUNT(*) as sku_count,
    SUM(available) as total_units,
    SUM(available_value) as stock_value,
    SUM(revenue_90d) as revenue,
    ROUND(100.0 * SUM(available_value) /
        NULLIF(SUM(SUM(available_value)) OVER (), 0), 1) as stock_value_pct,
    ROUND(100.0 * SUM(revenue_90d) /
        NULLIF(SUM(SUM(revenue_90d)) OVER (), 0), 1) as revenue_pct
FROM {views}v_abc_classification
GROUP BY abc_class
ORDER BY abc_class""",
    ),
    # ── Layer 4: actions ────────────────────────────────────────────────
    # Actionable recommendations.
    (
        "v_recommended_actions",
        """SELECT
    offer_id,
    sku,
    name,
    brand,
    category_name,
    available as units,
    available_value as value,
    days_since_sale,
    days_in_stock,
    status,
    CASE
        WHEN status = 'never_sold' AND days_in_stock > 180 THEN 'Return to supplier'
        WHEN status = 'never_sold' AND days_in_stock > 90 THEN 'Deep discount (70%+)'
        WHEN status = 'dead_stock' AND available_value > 10000 THEN 'Discount 50%'
        WHEN status = 'dead_stock' THEN 'Bundle with bestsellers'
        WHEN status = 'at_risk' THEN 'Promote / Feature'
        ELSE NULL
    END as action
FROM {views}v_sku_status
WHERE status != 'healthy'
ORDER BY available_value DESC""",
    ),
    # Low stock alerts.
    (
        "v_restock_alerts",
        """SELECT
    offer_id,
    sku,
    name,
    brand,
    available as units_left,
    days_since_sale,
    CASE
        WHEN available = 0 THEN 'OUT_OF_STOCK'
        WHEN available <= 3 THEN 'CRITICAL'
        WHEN available <= 10 THEN 'LOW'
    END as alert_level
FROM {views}v_sku_analysis
WHERE available <= 10
  AND (days_since_sale IS NULL OR days_since_sale <= 90)
ORDER BY available ASC""",
    ),
    # ── Layer 5: dead stock v2 ──────────────────────────────────────────
    # Cost-basis ranking, velocity tiers, ABC and GMROI inputs. The NPV
    # decision itself stays in Python, so the carrying rate and the
    # liquidation discount can be tuned without rebuilding the view.
    (
        "v_sku_dead_stock_v2",
        """WITH cost_ratio AS (
    -- Portfolio-wide cost-to-sale ratio for fallback when purchased_price is missing
    SELECT
        COALESCE(
            SUM(quantity * NULLIF(purchased_price, 0)) /
            NULLIF(SUM(quantity * NULLIF(price, 0)), 0),
            0.5
        ) as ratio
    FROM {offer_stocks}
    WHERE quantity > 0
),
sales_90 AS (
    SELECT product_id,
           SUM(quantity) as qty_sold_90d,
           SUM(quantity * price_sold) as revenue_90d
    FROM {order_lines}
    WHERE NOT is_return AND is_active_source
      AND order_date >= {today} - INTERVAL '90 days'
    GROUP BY product_id
),
sales_30 AS (
    SELECT product_id,
           SUM(quantity) as qty_sold_30d,
           SUM(quantity * price_sold) as revenue_30d
    FROM {order_lines}
    WHERE NOT is_return AND is_active_source
      AND order_date >= {today} - INTERVAL '30 days'
    GROUP BY product_id
),
base AS (
    SELECT
        s.offer_id,
        s.product_id,
        s.sku,
        s.name,
        s.brand,
        s.category_id,
        s.category_name,
        s.available,
        s.price,
        s.purchased_price,
        s.days_since_sale,
        s.days_in_stock,
        s.last_sale_date,
        COALESCE(
            NULLIF(s.purchased_price, 0),
            s.price * (SELECT ratio FROM cost_ratio)
        ) as effective_unit_cost,
        CASE
            WHEN s.purchased_price IS NULL OR s.purchased_price = 0
                THEN 'fallback'
            ELSE 'actual'
        END as cost_quality,
        COALESCE(s90.qty_sold_90d, 0) as qty_sold_90d,
        COALESCE(s90.revenue_90d, 0) as revenue_90d,
        COALESCE(s30.qty_sold_30d, 0) as qty_sold_30d,
        COALESCE(s30.revenue_30d, 0) as revenue_30d,
        COALESCE(a.abc_class, 'C') as abc_class
    FROM {views}v_sku_analysis s
    LEFT JOIN sales_90 s90 ON s.product_id = s90.product_id
    LEFT JOIN sales_30 s30 ON s.product_id = s30.product_id
    LEFT JOIN {views}v_abc_classification a ON s.offer_id = a.offer_id
    WHERE s.quantity > 0
)
SELECT
    b.*,
    b.available * b.price as sale_value,
    b.available * b.effective_unit_cost as cost_basis,
    CASE WHEN b.qty_sold_90d > 0
         THEN ROUND(b.available * 90.0 / b.qty_sold_90d, 0)
         ELSE NULL
    END as days_of_supply,
    CASE WHEN b.qty_sold_90d > 0 THEN ROUND(b.qty_sold_90d / 90.0, 3) ELSE 0 END as avg_daily_sales_90d,
    CASE WHEN b.qty_sold_30d > 0 THEN ROUND(b.qty_sold_30d / 30.0, 3) ELSE 0 END as avg_daily_sales_30d,
    CASE
        WHEN b.qty_sold_90d = 0 THEN 'frozen'
        WHEN b.available * 90.0 / b.qty_sold_90d > 365 THEN 'frozen'
        WHEN b.available * 90.0 / b.qty_sold_90d > 180 THEN 'cold'
        WHEN b.available * 90.0 / b.qty_sold_90d > 90 THEN 'warm'
        WHEN b.available * 90.0 / b.qty_sold_90d > 30 THEN 'healthy'
        ELSE 'hot'
    END as velocity_tier,
    -- Velocity decay: 30d rate vs 90d rate. <0.7 = slowing, >1.3 = accelerating
    CASE WHEN b.qty_sold_90d > 0 AND (b.qty_sold_90d / 90.0) > 0
         THEN ROUND(b.qty_sold_30d * 3.0 / b.qty_sold_90d, 2)
         ELSE NULL
    END as velocity_ratio_30_90,
    -- Annualized gross profit per SKU (revenue × 4 × margin)
    CASE WHEN b.price > 0
         THEN b.revenue_90d * 4.0 * ((b.price - b.effective_unit_cost) / b.price)
         ELSE 0
    END as annual_gross_profit,
    -- GMROI annualized: gross profit / cost_basis (avg inventory proxy = current)
    CASE WHEN (b.available * b.effective_unit_cost) > 0 AND b.price > 0
         THEN b.revenue_90d * 4.0 * ((b.price - b.effective_unit_cost) / b.price)
              / (b.available * b.effective_unit_cost)
         ELSE NULL
    END as gmroi
FROM base b""",
    ),
)


def inventory_view_selects(dialect: Dialect) -> tuple[tuple[str, str], ...]:
    """The eleven inventory views for one engine, in creation order.

    Returns (qualified view name, SELECT body). The caller decides between
    `CREATE OR REPLACE VIEW` (DuckDB, which rebuilds them on every connect)
    and `CREATE VIEW` (migration 0014, which freezes this rendering once).
    """
    return tuple(
        (
            f"{dialect.inventory_views}{name}",
            select.format(
                views=dialect.inventory_views,
                today=TODAY_IN_KYIV,
                sku_inventory_status=dialect.sku_inventory_status,
                categories=dialect.categories,
                offer_stocks=dialect.offer_stocks,
                order_lines=dialect.order_lines,
            ),
        )
        for name, select in _INVENTORY_VIEWS
    )


# ─── The managers' order statistics, one body (chain 5) ─────────────────────
#
# `first_order_date`, `last_order_date` and `order_count`, recomputed from the
# orders. DuckDB's `update_manager_stats` ran this with `DATE(ordered_at)`,
# which casts a TIMESTAMPTZ in the PROCESS's timezone: right in production only
# because the web container runs `TZ=Europe/Kyiv` (docker-compose.yml), a day
# early on a UTC laptop or in CI, and a day early in Postgres, whose session is
# UTC — for every order between 00:00 and 03:00 Kyiv. Measured on a throwaway
# DuckDB 1.5.5 and PostgreSQL 17.2 (chain 5's design, M3): orders at 22:30 UTC
# on 28.02 and 21:15 UTC on 31.07 gave 02-28 and 07-31 under UTC, 03-01 and
# 08-01 under Kyiv.
#
# So the date is spelled the way Silver spells it — `Dialect.kyiv_date`, the
# zone named in the statement — and production's answer does not move: under
# its `TZ=Europe/Kyiv` the two spellings are the same date. One text for both
# engines, so the chain's Postgres writer and DuckDB's cannot come to count a
# manager's orders differently. Silver reads none of these three columns, which
# is why neither writer raises the derivation signal for them
# (`core/pg_managers_write.py`). They count the orders a manager handled, an
# order to the company's own legal entity among them: activity, not revenue,
# which is all the owner's decision of 2026-11-14 moved.
_MANAGER_STATS_BODY = """
    UPDATE {managers} m
    SET
        first_order_date = stats.first_order,
        last_order_date = stats.last_order,
        order_count = stats.order_cnt
    FROM (
        SELECT
            manager_id,
            MIN({ordered_on}) AS first_order,
            MAX({ordered_on}) AS last_order,
            COUNT(*) AS order_cnt
        FROM {orders}
        WHERE manager_id IS NOT NULL
        GROUP BY manager_id
    ) stats
    WHERE m.id = stats.manager_id
"""


def manager_stats_sql(dialect: Dialect) -> str:
    """The managers' order statistics for one engine — see the body above."""
    return render_tables(_MANAGER_STATS_BODY, dialect,
                         ordered_on=dialect.kyiv_date("ordered_at"))
