"""DuckDBStore inventory methods."""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Sequence, Tuple
from zoneinfo import ZoneInfo

from core.sql_dialect import (
    POSTGRES, TODAY_IN_KYIV, Dialect,
)
from core import pg_inventory_write
from core import purchase_stops
from core import read_fallback
from core import restock
from core import stock_cost
from core import warehouse_stocks
from core.repositories.margin import _SKU_COST
from core.stock_margin import certificate_sql

logger = logging.getLogger(__name__)

_KYIV = ZoneInfo("Europe/Kyiv")

# ─── The goods, without the gift certificates ───────────────────────────────
#
# A gift certificate is money paid ahead, not goods (`core.stock_margin`): it
# has the cost of its card or none, and selling it off at a discount is
# nonsense. So «Обзор» analyses the goods alone, `{goods}` over the `name`
# every view carries, and only the stock cards at the top keep KeyCRM's whole
# total, naming the certificates' part of it. The views are frozen in
# revisions 0014 and 0015 over every offer, so what three of them aggregate
# (`v_inventory_summary`, `v_aging_buckets`, `v_abc_summary`) is aggregated
# here from the per-offer ones.
CERTIFICATES = certificate_sql("name")
GOODS = f"NOT {CERTIFICATES}"
GOODS_LINES = f"NOT {certificate_sql('l.catalog_product_name')}"

# The ABC classes of the goods, by `v_abc_classification`'s own rule: A is the
# first 80 % of 90 days' revenue, B the next 15 %. Its classes cannot be read
# as they stand: it ranks every offer in stock, and a product's sales are
# joined to each of its offers, so the electronic certificate, one product with
# an offer per nominal, stood among the best sellers once for each.
ABC_OF_GOODS = """ranked AS (
        SELECT offer_id, sku, name, brand, category_name, available,
               available_value, price, revenue_90d, qty_sold_90d,
               SUM(revenue_90d) OVER () AS total,
               SUM(revenue_90d) OVER (
                   ORDER BY revenue_90d DESC, offer_id
                   ROWS UNBOUNDED PRECEDING
               ) AS running
        FROM {views}v_abc_classification
        WHERE {goods}
    ),
    abc AS (
        SELECT ranked.*,
               CASE WHEN total > 0 AND running - revenue_90d < total * 0.8 THEN 'A'
                    WHEN total > 0 AND running - revenue_90d < total * 0.95 THEN 'B'
                    ELSE 'C'
               END AS abc_class
        FROM ranked
    )"""

# What storing the stock costs a year, as a share of what was paid for it, and
# the discount a product is imagined sold off at: what a product's decision is
# computed with unless an admin asks for other rates.
CARRYING_RATE = 0.25
LIQUIDATION_DISCOUNT = 0.50


def _render(sql: str, dialect: Dialect, **extra: Any) -> str:
    """One query's template, filled for one engine.

    The holes are the only difference between the two renderings, the contract
    the eleven views themselves keep (`core.sql_dialect.inventory_view_selects`).
    `gold_revenue_rollup` is the one that is a predicate rather than a name,
    because the two Golds genuinely differ in shape there; `goods`,
    `goods_lines` and `certificates` are the predicates above.
    """
    holes = dict(
        views=dialect.inventory_views,
        today=TODAY_IN_KYIV,
        offer_stocks=dialect.offer_stocks,
        order_lines=dialect.order_lines,
        sku_inventory_status=dialect.sku_inventory_status,
        inventory_history=dialect.inventory_history,
        gold_daily_revenue=dialect.gold_daily_revenue,
        gold_revenue_rollup=dialect.gold_revenue_rollup,
        goods=GOODS,
        goods_lines=GOODS_LINES,
        certificates=CERTIFICATES,
    )
    return sql.format(**holes, abc_of_goods=ABC_OF_GOODS.format(**holes),
                      sku_cost=_SKU_COST.format(**holes), **extra)


# ─── «Дозаказ»: one row per product for `core.restock` ──────────────────────
#
# The columns are `core.restock.COLUMNS`, in that order. Postgres only, like
# every read of this tab since step 14, so it is written for Postgres rather
# than as a shared body: `{today}` is the one hole.
#
# * Ordinary days. The days of a promotion planned now (the calendar,
#   `app.promotion_versions`, current version) are left out of every window
#   figure, units and days alike: the pace is an ordinary day's.
# * Days with nothing to sell. Availability (quantity less reserve, per offer,
#   summed per product) is walked back from now: what is available now
#   (`app.sku_inventory_status`, as `st` takes it) minus every change recorded
#   after the moment in question. A movement carries quantity and reserve on
#   both sides, and every change of a stored stock row writes one, so this is
#   the stored history exactly, offers re-created in KeyCRM included: the old
#   row stays in `bronze.offer_stocks` with its last quantity and the new one
#   arrives as `initial`. Movements of one sync share one instant and are
#   summed per instant first. A day is out of stock when it lies wholly inside
#   an interval with nothing available and nothing left the shelf that day.
#   `min_avail` below zero says a product's records do not add up.
# * Paid lines: not a return, a revenue source, not internal, above ₴1.
#   Everything that left the shelf: every line but a return.
# * Profit: the line less its units at today's average purchase price of the
#   product's offers (a price of 0 is no price).
# * Windows end yesterday: today's sales are not a whole day.
RESTOCK_SQL = """
WITH d AS (
    SELECT {today} AS today,
           (({today} - 180)::timestamp AT TIME ZONE 'Europe/Kyiv') AS w_start
),
promo AS (
    SELECT DISTINCT gs::date AS day
    FROM (
        SELECT DISTINCT ON (promotion_id) starts_on, ends_on, status
        FROM app.promotion_versions
        ORDER BY promotion_id, version DESC
    ) p
    CROSS JOIN d
    CROSS JOIN LATERAL generate_series(
        GREATEST(p.starts_on, d.today - 180), LEAST(p.ends_on, d.today - 1),
        interval '1 day') AS gs
    WHERE p.status = 'planned'
),
calendar AS (
    SELECT COUNT(*) FILTER (WHERE gs::date >= d.today - 90) AS days90,
           COUNT(*) AS days180
    FROM d
    CROSS JOIN generate_series(d.today - 180, d.today - 1, interval '1 day') AS gs
    WHERE NOT EXISTS (SELECT 1 FROM promo WHERE promo.day = gs::date)
),
cost AS (
    SELECT o.product_id, AVG(NULLIF(os.purchased_price, 0)) AS cost
    FROM bronze.offers o
    JOIN bronze.offer_stocks os ON os.id = o.id
    WHERE o.product_id IS NOT NULL
    GROUP BY 1
),
st AS (
    SELECT product_id, MIN(name) AS name, MIN(brand) AS brand, MAX(price) AS price,
           SUM(GREATEST(quantity - reserve, 0)) AS available
    FROM app.sku_inventory_status
    WHERE product_id <> 0
    GROUP BY 1
),
lines AS (
    SELECT l.product_id, l.order_date, l.sales_type, l.quantity, l.line_amount,
           (l.is_active_source AND l.sales_type <> 'internal' AND l.price_sold > 1) AS paid,
           NOT EXISTS (SELECT 1 FROM promo WHERE promo.day = l.order_date) AS ordinary
    FROM silver.order_lines l
    WHERE NOT l.is_return AND l.product_id IS NOT NULL
),
agg AS (
    SELECT x.product_id,
        SUM(x.quantity) FILTER (WHERE x.ordinary AND x.order_date >= d.today - 90 AND x.order_date < d.today) AS u90_all,
        SUM(x.quantity) FILTER (WHERE x.ordinary AND x.order_date >= d.today - 180 AND x.order_date < d.today) AS u180_all,
        SUM(x.quantity) FILTER (WHERE x.paid AND x.ordinary AND x.order_date >= d.today - 90 AND x.order_date < d.today) AS u90,
        SUM(x.line_amount) FILTER (WHERE x.paid AND x.ordinary AND x.order_date >= d.today - 90 AND x.order_date < d.today) AS rev90,
        SUM(x.line_amount - x.quantity * c.cost) FILTER (WHERE x.paid AND x.ordinary AND x.order_date >= d.today - 90 AND x.order_date < d.today) AS gp90,
        SUM(x.quantity) FILTER (WHERE x.paid AND x.ordinary AND x.order_date >= d.today - 90 AND x.order_date < d.today AND x.sales_type = 'b2b') AS bu90,
        SUM(x.quantity) FILTER (WHERE x.paid AND x.ordinary AND x.order_date >= d.today - 180 AND x.order_date < d.today) AS u180,
        SUM(x.line_amount) FILTER (WHERE x.paid AND x.ordinary AND x.order_date >= d.today - 180 AND x.order_date < d.today) AS rev180,
        SUM(x.line_amount - x.quantity * c.cost) FILTER (WHERE x.paid AND x.ordinary AND x.order_date >= d.today - 180 AND x.order_date < d.today) AS gp180,
        SUM(x.line_amount - x.quantity * c.cost) FILTER (WHERE x.paid
            AND x.order_date >= (date_trunc('month', d.today) - interval '12 months')::date
            AND x.order_date < date_trunc('month', d.today)::date) AS gp12m,
        SUM(x.line_amount) FILTER (WHERE x.paid
            AND x.order_date >= (date_trunc('month', d.today) - interval '12 months')::date
            AND x.order_date < date_trunc('month', d.today)::date) AS rev12m,
        SUM(x.quantity) FILTER (WHERE x.paid
            AND x.order_date >= (date_trunc('month', d.today) - interval '12 months')::date
            AND x.order_date < date_trunc('month', d.today)::date) AS u12m,
        COUNT(DISTINCT date_trunc('month', x.order_date)) FILTER (WHERE x.paid
            AND x.order_date >= (date_trunc('month', d.today) - interval '12 months')::date
            AND x.order_date < date_trunc('month', d.today)::date) AS months12,
        MIN(x.order_date) FILTER (WHERE x.paid) AS first_paid,
        MAX(x.order_date) FILTER (WHERE x.paid) AS last_paid
    FROM lines x
    CROSS JOIN d
    LEFT JOIN cost c USING (product_id)
    GROUP BY x.product_id
),
inst AS (
    SELECT m.product_id, m.recorded_at AS t,
           SUM(GREATEST(m.quantity_after - m.reserve_after, 0)
               - GREATEST(m.quantity_before - m.reserve_before, 0)) AS da
    FROM app.stock_movements m
    CROSS JOIN d
    WHERE m.product_id IS NOT NULL
      AND m.recorded_at IS NOT NULL
      AND m.recorded_at >= d.w_start
    GROUP BY 1, 2
),
timeline AS (
    SELECT i.product_id, i.t, i.da,
           COALESCE(st.available, 0) - COALESCE(SUM(i.da) OVER later, 0) AS a_after,
           LEAD(i.t) OVER forward AS t_next
    FROM inst i
    LEFT JOIN st USING (product_id)
    WINDOW later AS (PARTITION BY i.product_id ORDER BY i.t DESC
                     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
           forward AS (PARTITION BY i.product_id ORDER BY i.t)
),
first_iv AS (
    -- From the window's start to the first movement in it.
    SELECT DISTINCT ON (t.product_id) t.product_id, d.w_start AS s, t.t AS e, t.a_after - t.da AS a
    FROM timeline t
    CROSS JOIN d
    ORDER BY t.product_id, t.t
),
iv AS (
    SELECT product_id, t AS s, COALESCE(t_next, now()) AS e, a_after AS a
    FROM timeline
    UNION ALL
    SELECT product_id, s, e, a FROM first_iv
),
still AS (
    SELECT st.product_id, d.w_start AS s, now() AS e, st.available AS a
    FROM st
    CROSS JOIN d
    WHERE NOT EXISTS (SELECT 1 FROM inst i WHERE i.product_id = st.product_id)
),
zero_days AS (
    SELECT DISTINCT z.product_id, gs::date AS day
    FROM (SELECT * FROM iv UNION ALL SELECT * FROM still) z
    CROSS JOIN d
    CROSS JOIN LATERAL generate_series(
        CASE WHEN (z.s AT TIME ZONE 'Europe/Kyiv') = date_trunc('day', z.s AT TIME ZONE 'Europe/Kyiv')
             THEN (z.s AT TIME ZONE 'Europe/Kyiv')::date
             ELSE (z.s AT TIME ZONE 'Europe/Kyiv')::date + 1 END,
        (z.e AT TIME ZONE 'Europe/Kyiv')::date - 1,
        interval '1 day') AS gs
    WHERE z.a <= 0
      AND gs::date >= d.today - 180
      AND gs::date < d.today
      AND NOT EXISTS (SELECT 1 FROM promo WHERE promo.day = gs::date)
),
left_days AS (
    SELECT DISTINCT x.product_id, x.order_date AS day
    FROM lines x
    CROSS JOIN d
    WHERE x.order_date >= d.today - 180 AND x.order_date < d.today
),
out_days AS (
    SELECT z.product_id,
           COUNT(*) FILTER (WHERE z.day >= d.today - 90) AS out90,
           COUNT(*) AS out180
    FROM zero_days z
    CROSS JOIN d
    WHERE NOT EXISTS (SELECT 1 FROM left_days x WHERE x.product_id = z.product_id AND x.day = z.day)
    GROUP BY z.product_id
),
sanity AS (
    SELECT product_id, MIN(a) AS min_avail FROM iv GROUP BY 1
),
arrivals AS (
    -- `initial` is an offer seen with stock for the first time: an offer
    -- re-created in KeyCRM as often as a delivery, so it is no arrival.
    SELECT product_id,
           (MAX(recorded_at) FILTER (WHERE movement_type = 'stock_in') AT TIME ZONE 'Europe/Kyiv')::date AS last_in
    FROM app.stock_movements
    WHERE product_id IS NOT NULL
    GROUP BY 1
)
SELECT st.product_id, st.name, st.brand, st.price, cost.cost, st.available,
       cal.days90, COALESCE(o.out90, 0), cal.days180, COALESCE(o.out180, 0), s.min_avail,
       COALESCE(a.u90_all, 0), COALESCE(a.u180_all, 0), COALESCE(a.u90, 0), a.rev90, a.gp90,
       COALESCE(a.bu90, 0), COALESCE(a.u180, 0), a.rev180, a.gp180,
       a.gp12m, a.rev12m, COALESCE(a.u12m, 0), COALESCE(a.months12, 0),
       a.first_paid, a.last_paid, arrivals.last_in, d.today
FROM st
CROSS JOIN d
CROSS JOIN calendar cal
LEFT JOIN agg a USING (product_id)
LEFT JOIN cost USING (product_id)
LEFT JOIN out_days o USING (product_id)
LEFT JOIN sanity s USING (product_id)
LEFT JOIN arrivals USING (product_id)
ORDER BY st.product_id
"""


class InventoryMixin:

    # ─── Who answers /inventory: Postgres ────────────────────────────────────
    #
    # Eight methods, eleven views. The bodies are shared
    # (`core.sql_dialect.inventory_view_selects`, migration 0014), so what is
    # left here is rendering the table names. Since step 14's S14-07 the
    # router asks Postgres and nothing else: `KS_READ_INVENTORY` is not read,
    # and a failure is the 503 naming `inventory` that `fall_back` gave under
    # `KS_READ_FALLBACK=off`. Nothing here takes the DuckDB store's lock.

    async def _inventory_batch(
        self, queries: Sequence[Tuple[str, Sequence[Any]]], **extra: Any
    ) -> List[List[Tuple]]:
        """Several inventory queries against one Postgres connection.

        One connection rather than one per query, because `get_inventory_turnover`
        combines five results into one set of KPIs and `get_inventory_summary_v2`
        four into one summary, and taking one per query would let a writer
        interleave between them.

        One path since step 14's S14-07: the Postgres read, and on any failure
        a refusal — `read_fallback.refuse`, a 503 naming `inventory`. Without
        `KS_PG_DSN` the pool raises and that is the refusal.
        """
        from core import pg_inventory_read

        try:
            return await pg_inventory_read.fetch_many(
                [(_render(sql, POSTGRES, **extra), params) for sql, params in queries]
            )
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse("inventory", exc)

    async def _inventory_rows(
        self, sql: str, params: Sequence[Any] = (), **extra: Any
    ) -> List[Tuple]:
        """One inventory query, from Postgres."""
        batch = await self._inventory_batch([(sql, params)], **extra)
        return batch[0]

    async def upsert_offers(self, offers: List[Dict[str, Any]]) -> int:
        """Hand the offers to the Rust worker, which writes them.

        Offers link offer_id to product_id, enabling proper joins between
        offer_stocks and products tables.

        Args:
            offers: List of offer dicts from KeyCRM API (/offers endpoint)

        Returns:
            Number of offers upserted
        """
        if not offers:
            return 0

        from core import k2_executor

        return int((await k2_executor.hand_over("offers", offers))["offers"])

    async def upsert_stocks(self, stocks: List[Dict[str, Any]]) -> int:
        """Hand the stock levels to the Rust worker, which writes them and the
        movements they imply (`app.stock_movements`, the only record of one).

        Args:
            stocks: List of stock dicts from KeyCRM API (offers/stocks endpoint)

        Returns:
            Number of stocks upserted
        """
        if not stocks:
            return 0

        from core import k2_executor

        return int((await k2_executor.hand_over("stocks", stocks))["stocks"])

    async def refresh_sku_inventory_status(self) -> int:
        """Refresh Layer 1: sku_inventory_status from source tables.

        Combines data from offer_stocks, offers, products, and orders to create
        a denormalized view of current inventory with last sale dates.

        Returns:
            Number of SKUs in the refreshed table
        """
        # One transaction, because `first_seen_at` is carried forward out of
        # the table's own previous contents and exists nowhere else. As four
        # autocommit statements, a failure after the DELETE — a kill, or the
        # INSERT dying on a column the table gained since — left the table
        # empty and committed: the hourly replica shipped zero rows to
        # Postgres, the leftover temp table wedged every later call until a
        # restart, and the next boot rebuilt from an empty carry-forward, so
        # every SKU's first-seen date reset to today in both stores at once.
        count = await pg_inventory_write.rebuild_sku_inventory_status()
        logger.info(f"Refreshed sku_inventory_status: {count} SKUs")
        return count

    async def record_sku_inventory_snapshot(self) -> bool:
        """Record Layer 2: daily per-SKU snapshot.

        Only records one snapshot per day. Returns True if recorded, False if already exists.
        """
        return await pg_inventory_write.record_sku_inventory_snapshot()

    async def get_stock_summary(self, limit: int = 20) -> Dict[str, Any]:
        """The stock cards at the top of `/inventory`, from whichever engine.

        WHY THIS READS `sku_inventory_status` AND NOT `offer_stocks`

        It read `offer_stocks` joined to `offers` and `products` for the
        product name, and that join is the only reason it was the last route
        on the tab still tied to DuckDB: `offers` is not in Postgres. It never
        needed to be. `sku_inventory_status` is rebuilt from exactly those
        three tables, takes `p.name` through the identical two LEFT JOINs, and
        is already replicated — so the name was on the row all along.

        Proven on the production catalogue before the change, not assumed: the
        same 892 offers on both sides, `quantity`, `reserve`, `price` and
        `purchased_price` differing on zero rows, and every one of the eight
        aggregates below identical — 303 in stock, 583 out, 61 low, 17 172
        available, ₴15 544 143.00.

        One source rather than two also gives the page one clock. The rebuild
        follows the stock sync in the same block, so the two tables agree
        within a tick, but they are separately committed: reading the summary
        from one and the lists below it from the other would let a failed
        rebuild put fresh headline numbers above stale rows, with nothing on
        screen saying so.

        THE RESPONSE IS EXACTLY WHAT THE PAGE RENDERS

        It used to be more. An `outOfStock` list — its own query, twenty rows
        joined three ways — that no component ever read, and four summary
        fields in the same state: `totalOffers`, `averageQuantity`, `costValue`
        and `reserveCostValue`. The last two were not even declared in the
        frontend's `StockSummaryResponse`, which is how they went unnoticed
        while being computed on every request. `outOfStockCount`, the number
        on the card, is the only out-of-stock figure the page shows.

        THE `sku` OF AN OFFER THAT HAS NONE

        `sku_inventory_status` substitutes the offer id when KeyCRM sends no
        SKU (`COALESCE(os.sku, CAST(os.id AS VARCHAR))`) — seven offers today.
        So those rows gain a label here where they used to render blank, and
        the summary now agrees with every other list on the same tab, which
        has always shown them that way. Restoring the blank is not available:
        113 offers have a real SKU equal to their own id, so `NULLIF` would
        blank 113 to recover 7.
        """
        # Every column here is rendered. `total_offers`, the two cost sums and
        # the average *quantity* used to ride along and reach no component —
        # two of them were not even declared in the frontend's type, which is
        # how they stayed invisible. `tests/unit/test_stock_summary_contract.py`
        # now compares the two sides so a field cannot go dead quietly again.
        stats_sql = """
            SELECT
                COUNT(*) FILTER (WHERE quantity > 0)                  AS in_stock,
                COUNT(*) FILTER (WHERE quantity = 0)                  AS out_of_stock,
                COUNT(*) FILTER (WHERE quantity > 0
                                   AND quantity <= 5)                 AS low_stock,
                -- available = MAX(0, quantity - reserve), matching what KeyCRM
                -- displays. One offer is oversold (1 in stock, 3 reserved), so
                -- the floor is load-bearing rather than defensive.
                SUM(GREATEST(0, quantity - reserve))                  AS available_qty,
                SUM(reserve)                                          AS total_reserve,
                SUM(GREATEST(0, quantity - reserve) * price)          AS available_value,
                SUM(reserve * price)                                  AS reserve_value,
                -- The part of the value that is gift certificates, which the
                -- blocks below leave out: they are not goods.
                SUM(GREATEST(0, quantity - reserve) * price)
                    FILTER (WHERE {certificates})                     AS certificates_value,
                -- The freshness of the rows on screen, and the reason it is
                -- read from the data rather than from a sync log: every
                -- rebuild stamps one value across the whole table, and it is
                -- carried into Postgres verbatim. So it reads the same from
                -- either engine, and when the mirror stalls it stays where it
                -- was instead of claiming the copy is as new as the source.
                MAX(updated_at)                                       AS snapshot_at
            FROM {sku_inventory_status}
        """
        # `offer_id` closes every ORDER BY: two engines break a tie differently,
        # and where a LIMIT falls inside the tied group they return different
        # rows rather than the same rows reordered.
        top_sql = """
            SELECT sku, quantity, reserve, price, name
            FROM {sku_inventory_status}
            WHERE quantity > 0
            ORDER BY quantity DESC, offer_id
            LIMIT ?
        """
        low_sql = """
            SELECT sku, quantity, reserve, price, name
            FROM {sku_inventory_status}
            WHERE quantity > 0 AND quantity <= 5
            ORDER BY quantity ASC, offer_id
            LIMIT 20
        """
        # The mean of every day recorded. It was the mean of the first and the
        # last alone, which a delivery or a sale between them never reached.
        avg_sql = """
            SELECT AVG(total_value), COUNT(*)
            FROM {inventory_history}
            WHERE date >= {today} - INTERVAL '30 days'
        """

        stats_rows, top_by_qty, low_stock, avg_rows = (
            await self._inventory_batch([
                (stats_sql, []),
                (top_sql, [int(limit)]),
                (low_sql, []),
                (avg_sql, []),
            ])
        )
        # Unpacked rather than indexed. Dropping two columns from the SELECT
        # above silently renumbered every index after them, and a shifted
        # index is a wrong number on a dashboard rather than an error. A wrong
        # arity here raises on the spot. (`low_stock` is already the list, so
        # the counts are suffixed rather than shadowing it.)
        (in_stock_count, out_of_stock_count, low_stock_count, available_qty,
         total_reserve, available_value, reserve_value, certificates_value,
         snapshot_at) = stats_rows[0]
        # The days recorded, or the stock as it is now while there are none.
        recorded_value, avg_data_points = avg_rows[0]
        avg_value = float((recorded_value if avg_data_points else available_value) or 0)

        # Normalised to UTC before it becomes a string, and this is not
        # cosmetic: DuckDB renders a TIMESTAMPTZ in the session's timezone —
        # `Europe/Kyiv` in the web container — while asyncpg hands back UTC.
        # The two engines hold the same instant and would have returned
        # different strings for it, which is the shape of the ClickHouse
        # cohort defect of 2026-08-31. A naive value is read as UTC, the
        # convention `CURRENT_TIMESTAMP` writes it in.
        if snapshot_at is not None:
            if snapshot_at.tzinfo is None:
                snapshot_at = snapshot_at.replace(tzinfo=timezone.utc)
            snapshot_at = snapshot_at.astimezone(timezone.utc)

        return {
            "summary": {
                "inStockCount": in_stock_count or 0,
                "outOfStockCount": out_of_stock_count or 0,
                "lowStockCount": low_stock_count or 0,
                "totalQuantity": available_qty or 0,
                "totalReserve": total_reserve or 0,
                "totalValue": float(available_value or 0),   # sale price
                "reserveValue": float(reserve_value or 0),   # sale price
                "certificatesValue": float(certificates_value or 0),   # of totalValue
                "averageValue": round(avg_value, 2),
                "avgDataPoints": avg_data_points,
            },
            "topByQuantity": [
                {"sku": r[0], "quantity": r[1], "reserve": r[2],
                 "price": float(r[3] or 0), "name": r[4]}
                for r in top_by_qty
            ],
            "lowStock": [
                {"sku": r[0], "quantity": r[1], "reserve": r[2],
                 "price": float(r[3] or 0), "name": r[4]}
                for r in low_stock
            ],
            # Both engines hand back an aware datetime; the field has always
            # been a string on the wire.
            "lastSync": snapshot_at.isoformat() if snapshot_at else None,
        }

    async def record_inventory_snapshot(self, force: bool = False) -> bool:
        """Record daily inventory snapshot for average calculation.

        Only records one snapshot per day. Returns True if recorded, False if already exists.

        Args:
            force: If True, delete existing snapshot and re-record
        """
        return await pg_inventory_write.record_inventory_snapshot(force=force)

    async def get_average_inventory(self, days: int = 30) -> Dict[str, Any]:
        """Calculate average inventory over a period.

        Uses formula: (Beginning Inventory + Ending Inventory) / 2
        Also provides daily average if more data points available.

        Args:
            days: Number of days to look back (default 30)

        Returns:
            Dict with average inventory metrics
        """
        rows = await self._inventory_rows("""
            WITH period_data AS (
                SELECT
                    date,
                    total_quantity,
                    total_value,
                    ROW_NUMBER() OVER (ORDER BY date ASC) as rn_asc,
                    ROW_NUMBER() OVER (ORDER BY date DESC) as rn_desc
                FROM {inventory_history}
                WHERE date >= {today} - INTERVAL '{days} days'
            )
            SELECT
                -- Beginning inventory (oldest in period)
                MAX(CASE WHEN rn_asc = 1 THEN total_quantity END) as beginning_qty,
                MAX(CASE WHEN rn_asc = 1 THEN total_value END) as beginning_value,
                MAX(CASE WHEN rn_asc = 1 THEN date END) as beginning_date,
                -- Ending inventory (most recent)
                MAX(CASE WHEN rn_desc = 1 THEN total_quantity END) as ending_qty,
                MAX(CASE WHEN rn_desc = 1 THEN total_value END) as ending_value,
                MAX(CASE WHEN rn_desc = 1 THEN date END) as ending_date,
                -- Daily averages
                AVG(total_quantity) as avg_daily_qty,
                AVG(total_value) as avg_daily_value,
                COUNT(*) as data_points
            FROM period_data
        """, days=int(days))
        result = rows[0] if rows else None

        if not result or not result[0]:
            # No historical data, use the current snapshot (sale/retail price).
            # A second round trip rather than a batch: these two are
            # alternatives, not a pair, so there is no shared snapshot to hold
            # them inside.
            current = (await self._inventory_rows("""
                SELECT
                    COALESCE(SUM(quantity - reserve), 0),
                    COALESCE(SUM((quantity - reserve) * price), 0)
                FROM {offer_stocks}
            """))[0]

            return {
                "averageQuantity": current[0] or 0,
                "averageValue": float(current[1] or 0),
                "beginningQuantity": None,
                "endingQuantity": current[0] or 0,
                "beginningValue": None,
                "endingValue": float(current[1] or 0),
                "dataPoints": 0,
                "periodDays": days,
                "message": "No historical data yet. Average based on current snapshot.",
            }

        beginning_qty = result[0] or 0
        beginning_value = float(result[1] or 0)
        ending_qty = result[3] or 0
        ending_value = float(result[4] or 0)

        # Calculate averages using (Beginning + Ending) / 2
        avg_qty = (beginning_qty + ending_qty) / 2
        avg_value = (beginning_value + ending_value) / 2

        return {
            "averageQuantity": round(avg_qty),
            "averageValue": round(avg_value, 2),
            "beginningQuantity": beginning_qty,
            "beginningValue": beginning_value,
            "beginningDate": str(result[2]) if result[2] else None,
            "endingQuantity": ending_qty,
            "endingValue": ending_value,
            "endingDate": str(result[5]) if result[5] else None,
            "dailyAverageQuantity": round(float(result[6] or 0)),
            "dailyAverageValue": round(float(result[7] or 0), 2),
            "dataPoints": result[8] or 0,
            "periodDays": days,
        }

    async def get_inventory_trend(
        self,
        days: int = 90,
        granularity: str = "daily"
    ) -> Dict[str, Any]:
        """Get inventory trend over time for charting.

        Args:
            days: Number of days to look back (default 90)
            granularity: 'daily' or 'monthly'

        Returns:
            Dict with labels, values, quantities for trend chart
        """
        if granularity == "monthly":
            # Monthly aggregation. `DATE_TRUNC` returns a DATE in DuckDB and a
            # TIMESTAMP in Postgres, which `strftime` renders identically —
            # the label is the same string either way.
            result = await self._inventory_rows("""
                SELECT
                    DATE_TRUNC('month', date) as period,
                    AVG(total_quantity) as avg_quantity,
                    AVG(total_value) as avg_value,
                    AVG(total_reserve) as avg_reserve,
                    MIN(total_quantity) as min_quantity,
                    MAX(total_quantity) as max_quantity,
                    MIN(total_value) as min_value,
                    MAX(total_value) as max_value,
                    COUNT(*) as data_points
                FROM {inventory_history}
                WHERE date >= {today} - INTERVAL '{days} days'
                GROUP BY DATE_TRUNC('month', date)
                ORDER BY period
            """, days=int(days))

            labels = [row[0].strftime('%b %Y') for row in result if row[0]]
            quantities = [round(row[1] or 0) for row in result]
            values = [round(float(row[2] or 0), 2) for row in result]
            reserves = [round(row[3] or 0) for row in result]

            return {
                "labels": labels,
                "quantity": quantities,
                "value": values,
                "reserve": reserves,
                "granularity": "monthly",
                "periodDays": days,
                "dataPoints": len(result),
            }

        # Daily data
        result = await self._inventory_rows("""
            SELECT
                date,
                total_quantity,
                total_value,
                total_reserve,
                sku_count
            FROM {inventory_history}
            WHERE date >= {today} - INTERVAL '{days} days'
            ORDER BY date
        """, days=int(days))

        labels = [row[0].strftime('%d %b') for row in result if row[0]]
        quantities = [row[1] or 0 for row in result]
        values = [float(row[2] or 0) for row in result]
        reserves = [row[3] or 0 for row in result]
        sku_counts = [row[4] or 0 for row in result]

        # Calculate changes
        changes = []
        for i, val in enumerate(values):
            if i == 0:
                changes.append(0)
            else:
                changes.append(round(val - values[i - 1], 2))

        return {
            "labels": labels,
            "quantity": quantities,
            "value": values,
            "reserve": reserves,
            "skuCount": sku_counts,
            "valueChange": changes,
            "granularity": "daily",
            "periodDays": days,
            "dataPoints": len(result),
            "summary": {
                "startValue": values[0] if values else 0,
                "endValue": values[-1] if values else 0,
                "change": round(values[-1] - values[0], 2) if len(values) > 1 else 0,
                "changePercent": round((values[-1] - values[0]) / values[0] * 100, 1) if len(values) > 1 and values[0] > 0 else 0,
                "minValue": min(values) if values else 0,
                "maxValue": max(values) if values else 0,
            } if values else None,
        }

    async def get_inventory_summary_v2(self) -> Dict[str, Any]:
        """Get inventory summary using Layer 3 views, over the goods alone.

        Returns:
            Dict with summary by status, aging buckets, and category velocity
        """
        summary, total_rows, aging, velocity = await self._inventory_batch((
            ("""
                SELECT status, COUNT(*), SUM(available), SUM(available_value),
                       ROUND(100.0 * SUM(available_value)
                             / NULLIF(SUM(SUM(available_value)) OVER (), 0), 1)
                FROM {views}v_sku_status
                WHERE {goods}
                GROUP BY status
                ORDER BY 1
            """, ()),
            ("""
                SELECT COUNT(*), SUM(available), SUM(available_value)
                FROM {views}v_sku_status
                WHERE {goods}
            """, ()),
            # Both of these become a list the page renders in order, so the
            # order is part of the answer and cannot be left to the planner.
            # The buckets are `v_aging_buckets`'.
            ("""
                SELECT CASE WHEN days_since_sale IS NULL THEN '6. Never sold'
                            WHEN days_since_sale <= 30 THEN '1. 0-30 days'
                            WHEN days_since_sale <= 90 THEN '2. 31-90 days'
                            WHEN days_since_sale <= 180 THEN '3. 91-180 days'
                            WHEN days_since_sale <= 365 THEN '4. 181-365 days'
                            ELSE '5. 365+ days'
                       END AS bucket,
                       COUNT(*), SUM(available), SUM(available_value)
                FROM {views}v_sku_analysis
                WHERE quantity > 0 AND {goods}
                GROUP BY bucket
                ORDER BY bucket
            """, ()),
            # `v_category_velocity` never had one at all: the eleven rows came
            # back in whatever order the plan produced, which is why moving the
            # rollup to the line level permuted them. NULL is the uncategorised
            # bucket and both engines default to NULLS LAST for ASC — stated
            # rather than relied on.
            ("""
                SELECT * FROM {views}v_category_velocity
                ORDER BY category_id NULLS LAST
            """, ()),
        ))
        total = total_rows[0]

        summary_dict = {}
        for row in summary:
            status, sku_count, units, value, pct = row
            summary_dict[status] = {
                "skuCount": sku_count,
                "quantity": units or 0,
                "value": float(value or 0),
                "valuePercent": float(pct or 0),
            }

        aging_buckets = [
            {"bucket": row[0], "skuCount": row[1], "units": row[2], "value": float(row[3] or 0)}
            for row in aging
        ]

        category_thresholds = [
            {
                "categoryId": row[0],
                "categoryName": row[1] or "Uncategorized",
                "sampleSize": row[2],
                "p50": int(row[3]) if row[3] else None,
                "p75": int(row[4]) if row[4] else None,
                "p90": int(row[5]) if row[5] else None,
                "thresholdDays": int(row[6]) if row[6] else 180,
            }
            for row in velocity
        ]

        return {
            "summary": {
                "healthy": summary_dict.get("healthy", {"skuCount": 0, "quantity": 0, "value": 0, "valuePercent": 0}),
                "overstocked": summary_dict.get("overstocked", {"skuCount": 0, "quantity": 0, "value": 0, "valuePercent": 0}),
                "atRisk": summary_dict.get("at_risk", {"skuCount": 0, "quantity": 0, "value": 0, "valuePercent": 0}),
                "deadStock": summary_dict.get("dead_stock", {"skuCount": 0, "quantity": 0, "value": 0, "valuePercent": 0}),
                "neverSold": summary_dict.get("never_sold", {"skuCount": 0, "quantity": 0, "value": 0, "valuePercent": 0}),
                "total": {
                    "skuCount": total[0] or 0,
                    "quantity": total[1] or 0,
                    "value": float(total[2] or 0),
                },
            },
            "agingBuckets": aging_buckets,
            "categoryThresholds": category_thresholds,
        }

    async def get_dead_stock_items_v2(self, limit: int = 100) -> List[Dict[str, Any]]:
        """Get dead stock and at-risk items using Layer 3 views.

        Returns:
            List of items with status != healthy
        """
        items = await self._inventory_rows("""
            SELECT
                offer_id, sku, name, brand, category_name,
                available, available_value, price,
                days_since_sale, days_in_stock, threshold_days,
                days_of_supply, status
            FROM {views}v_sku_status
            WHERE status != 'healthy' AND {goods}
            -- Two SKUs of equal value straddled the cut on real data, and each
            -- engine picked its own order. `offer_id` decides it.
            ORDER BY available_value DESC, offer_id
            LIMIT ?
        """, [limit])

        return [
            {
                "id": row[0],
                "sku": row[1],
                "name": row[2],
                "brand": row[3],
                "categoryName": row[4],
                "quantity": row[5],
                "value": float(row[6] or 0),
                "price": float(row[7] or 0),
                "daysSinceSale": row[8],
                "daysInStock": row[9],
                "thresholdDays": row[10],
                "daysOfSupply": int(row[11]) if row[11] is not None else None,
                "status": row[12],
            }
            for row in items
        ]

    async def get_all_skus_deep(
        self,
        carrying_rate: float = CARRYING_RATE,
        liquidation_discount: float = LIQUIDATION_DISCOUNT,
        *,
        shows_cost: bool,
    ) -> List[Dict[str, Any]]:
        """All SKUs with full NPV/decision computation, sorted by excess capital desc.

        Same per-SKU enrichment as get_dead_stock_deep, but returns only the items
        list (no aggregates). Used by the SKU rotation table — client filters/sorts.
        Without `shows_cost` the cost is null and the excess is ranked at sale
        price (`core.stock_cost`).
        """
        full = await self.get_dead_stock_deep(
            limit=None,
            carrying_rate=carrying_rate,
            liquidation_discount=liquidation_discount,
            shows_cost=shows_cost,
        )
        return full["items"]

    async def get_dead_stock_deep(
        self,
        limit: int | None = 100,
        carrying_rate: float = CARRYING_RATE,
        liquidation_discount: float = LIQUIDATION_DISCOUNT,
        *,
        shows_cost: bool,
    ) -> Dict[str, Any]:
        """Dead-stock analysis with cost basis, GMROI, and NPV-based recommendation.

        Args:
            limit: Max items in the items list (sorted by excess capital cost)
            carrying_rate: Annual carrying cost as fraction of cost basis (default 25%)
            liquidation_discount: Discount fraction for liquidation NPV (default 0.5 = -50%)
            shows_cost: The admin's answer. Anybody else's carries no figure
                computed from the purchase price, its items are the ones with
                the most excess at sale price, and its decisions are those of
                the standing rates, whatever it asks for (`core.stock_cost`).

        Returns:
            Dict with items, quadrantMatrix, concentration, costQuality, gmroiDistribution
        """
        if not shows_cost:
            carrying_rate, liquidation_discount = CARRYING_RATE, LIQUIDATION_DISCOUNT

        # Velocity tier ordering — used everywhere we render the matrix
        TIERS = ["hot", "healthy", "warm", "cold", "frozen"]
        ABCS = ["A", "B", "C"]
        OPTIMAL_DAYS = 60  # baseline for excess_capital_cost

        # `abc` holds the goods in stock and nothing else, so the join leaves the
        # certificates out as well as giving the class.
        rows = await self._inventory_rows("""
            WITH {abc_of_goods}
            SELECT
                offer_id, d.sku, d.name, d.brand, d.category_name,
                d.available, d.price, d.purchased_price, d.effective_unit_cost, d.cost_quality,
                d.sale_value, d.cost_basis,
                d.days_since_sale, d.days_in_stock, d.last_sale_date,
                d.qty_sold_30d, d.qty_sold_90d, d.revenue_30d, d.revenue_90d,
                d.avg_daily_sales_30d, d.avg_daily_sales_90d,
                d.days_of_supply, d.velocity_tier, d.velocity_ratio_30_90,
                abc.abc_class, d.annual_gross_profit, d.gmroi
            FROM {views}v_sku_dead_stock_v2 d
            JOIN abc USING (offer_id)
            -- Python sorts these by excess capital, and `sorted` is stable, so
            -- without a key here every tie — every SKU with no excess at all —
            -- would land in whatever order the engine chose.
            ORDER BY offer_id
        """)

        items_full: List[Dict[str, Any]] = []
        for r in rows:
            (offer_id, sku, name, brand, category_name,
             available, price, purchased_price, effective_unit_cost, cost_quality,
             sale_value, cost_basis,
             days_since_sale, days_in_stock, last_sale_date,
             qty_sold_30d, qty_sold_90d, revenue_30d, revenue_90d,
             avg_daily_sales_30d, avg_daily_sales_90d,
             days_of_supply, velocity_tier, velocity_ratio_30_90,
             abc_class, annual_gross_profit, gmroi) = r

            available = available or 0
            cost_basis = float(cost_basis or 0)
            sale_value = float(sale_value or 0)
            adv90 = float(avg_daily_sales_90d or 0)
            dos = float(days_of_supply) if days_of_supply is not None else None

            # Excess capital cost (above OPTIMAL_DAYS supply)
            excess_units = max(0, available - adv90 * OPTIMAL_DAYS)
            unit_cost = float(effective_unit_cost or 0)
            excess_capital_cost = excess_units * unit_cost
            # The same excess at sale price: what anybody but an admin is
            # ranked by (`core.stock_cost`).
            excess_sale_value = excess_units * float(price or 0)

            # NPV: hold for 1 year vs liquidate now at discount
            # Liquidate: sale at (1 - discount), recover cash immediately
            liq_revenue = sale_value * (1 - liquidation_discount)
            liq_npv = liq_revenue - cost_basis

            # Hold: gross profit from natural sell-through over 1 year, minus carrying
            if dos is not None and dos <= 365 and adv90 > 0:
                # All units sell within a year
                hold_gross_profit = float(annual_gross_profit or 0) * (min(dos, 365) / 365.0)
                # Approx avg capital tied up = cost_basis × (months_until_sold / 12) × 0.5
                months = min(12.0, dos / 30.0)
                hold_carry_cost = cost_basis * carrying_rate * (months / 12.0) * 0.5
                hold_npv = hold_gross_profit - hold_carry_cost
            elif adv90 > 0:
                # Only fraction sells in 1 year, rest stays frozen
                hold_gross_profit = float(annual_gross_profit or 0)
                hold_carry_cost = cost_basis * carrying_rate
                hold_npv = hold_gross_profit - hold_carry_cost
            else:
                # No sales at all — pure burn
                hold_npv = -cost_basis * carrying_rate

            # Decision logic: liquidate if NPV-positive AND velocity is bad
            if velocity_tier in ("frozen", "cold") and liq_npv > hold_npv:
                decision = "LIQUIDATE"
            elif velocity_tier in ("frozen", "cold"):
                decision = "PROMO"
            elif velocity_tier == "warm" and dos is not None and dos > 180:
                decision = "PROMO"
            else:
                decision = "HOLD"

            items_full.append({
                "offerId": offer_id,
                "sku": sku,
                "name": name,
                "brand": brand,
                "categoryName": category_name,
                "abcClass": abc_class,
                "velocityTier": velocity_tier,
                "units": available,
                "price": float(price or 0),
                "purchasedPrice": float(purchased_price) if purchased_price else None,
                "effectiveUnitCost": unit_cost,
                "costQuality": cost_quality,  # 'actual' or 'fallback'
                "saleValue": sale_value,
                "costBasis": cost_basis,
                "excessCapitalCost": excess_capital_cost,
                "excessSaleValue": excess_sale_value,
                "daysSinceSale": days_since_sale,
                "daysInStock": days_in_stock,
                "daysOfSupply": int(dos) if dos is not None else None,
                "qtySold30d": qty_sold_30d or 0,
                "qtySold90d": qty_sold_90d or 0,
                "revenue30d": float(revenue_30d or 0),
                "revenue90d": float(revenue_90d or 0),
                "avgDailySales30d": float(avg_daily_sales_30d or 0),
                "avgDailySales90d": adv90,
                "velocityRatio30to90": float(velocity_ratio_30_90) if velocity_ratio_30_90 is not None else None,
                "annualGrossProfit": float(annual_gross_profit or 0),
                "gmroi": float(gmroi) if gmroi is not None else None,
                "npvHold": hold_npv,
                "npvLiquidate": liq_npv,
                "decision": decision,
            })

        # ─── Build aggregates ─────────────────────────────────────────────────
        # Quadrant matrix: ABC × velocity_tier
        matrix = {a: {t: {"skuCount": 0, "units": 0, "costBasis": 0.0,
                          "saleValue": 0.0, "revenue90d": 0.0}
                      for t in TIERS} for a in ABCS}
        for it in items_full:
            cell = matrix[it["abcClass"]][it["velocityTier"]]
            cell["skuCount"] += 1
            cell["units"] += it["units"]
            cell["costBasis"] += it["costBasis"]
            cell["saleValue"] += it["saleValue"]
            cell["revenue90d"] += it["revenue90d"]

        # Concentration / Pareto over excess_capital_cost
        items_by_excess = sorted(items_full, key=lambda x: x["excessCapitalCost"], reverse=True)
        total_excess = sum(it["excessCapitalCost"] for it in items_full)
        total_cost_basis = sum(it["costBasis"] for it in items_full)

        def _share(n: int) -> Dict[str, Any]:
            head = items_by_excess[:n]
            head_sum = sum(it["excessCapitalCost"] for it in head)
            return {
                "topN": n,
                "excessCapitalCost": head_sum,
                "share": (head_sum / total_excess) if total_excess > 0 else 0,
            }

        concentration = {
            "totalExcessCapitalCost": total_excess,
            "totalCostBasis": total_cost_basis,
            "top10": _share(10),
            "top20": _share(20),
            "top50": _share(50),
        }

        # Cost quality
        actual_count = sum(1 for it in items_full if it["costQuality"] == "actual")
        fallback_count = len(items_full) - actual_count
        actual_basis = sum(it["costBasis"] for it in items_full if it["costQuality"] == "actual")
        cost_quality = {
            "actualSkus": actual_count,
            "fallbackSkus": fallback_count,
            "actualPct": round(100.0 * actual_count / len(items_full), 1) if items_full else 0,
            "actualCostBasis": actual_basis,
            "fallbackCostBasis": total_cost_basis - actual_basis,
        }

        # GMROI distribution
        gmrois = [it["gmroi"] for it in items_full if it["gmroi"] is not None and it["gmroi"] > 0]
        gmrois.sort()
        if gmrois:
            n = len(gmrois)
            median = gmrois[n // 2]
            p25 = gmrois[n // 4]
            p75 = gmrois[(3 * n) // 4]
        else:
            median = p25 = p75 = 0
        under_100_skus = [it for it in items_full
                          if it["gmroi"] is not None and it["gmroi"] < 1.0 and it["costBasis"] > 0]
        gmroi_distribution = {
            "median": median,
            "p25": p25,
            "p75": p75,
            "under100Count": len(under_100_skus),
            "under100CostBasis": sum(it["costBasis"] for it in under_100_skus),
            "benchmarkRange": [2.0, 4.0],  # 200-400% benchmark for cosmetics
        }

        # Liquidation queue summary (decision == LIQUIDATE)
        liq = [it for it in items_full if it["decision"] == "LIQUIDATE"]
        liquidation_summary = {
            "skuCount": len(liq),
            "costBasis": sum(it["costBasis"] for it in liq),
            "saleValue": sum(it["saleValue"] for it in liq),
            "recoveryAtDiscount": sum(it["saleValue"] * (1 - liquidation_discount) for it in liq),
            "carryingCostSavedPerYear": sum(it["costBasis"] * carrying_rate for it in liq),
            "discount": liquidation_discount,
        }

        answer = {
            "items": items_by_excess,
            "quadrantMatrix": matrix,
            "concentration": concentration,
            "costQuality": cost_quality,
            "gmroiDistribution": gmroi_distribution,
            "liquidationSummary": liquidation_summary,
            "params": {
                "carryingRate": carrying_rate,
                "liquidationDiscount": liquidation_discount,
                "optimalDays": OPTIMAL_DAYS,
            },
        }
        if not shows_cost:
            # Ranked again before the cut, so the items kept are the ones
            # with the most excess at sale price, not at cost.
            answer = stock_cost.analysis_without_cost(answer)
        if limit is not None:
            answer["items"] = answer["items"][:limit]
        return answer

    async def get_brand_rotation(
        self, min_skus: int = 1, *, shows_cost: bool,
    ) -> List[Dict[str, Any]]:
        """Brand-level rotation scorecard from v_sku_dead_stock_v2.

        Returns list of brands sorted by frozen capital (descending).
        Each brand: rotation days, GMROI, cost basis, sale value, 90d revenue,
        SKU count, frozen SKU share. Without `shows_cost` the cost and the
        profit are null and the brands are ranked by their stock at sale price
        (`core.stock_cost`).
        """
        rows = await self._inventory_rows("""
            SELECT
                COALESCE(NULLIF(brand, ''), '—') as brand,
                COUNT(*) as sku_count,
                SUM(CASE WHEN velocity_tier IN ('frozen','cold') THEN 1 ELSE 0 END) as frozen_skus,
                SUM(available) as units,
                SUM(cost_basis) as cost_basis,
                SUM(sale_value) as sale_value,
                SUM(revenue_90d) as revenue_90d,
                SUM(qty_sold_90d) as qty_sold_90d,
                SUM(annual_gross_profit) as annual_gross_profit
            FROM {views}v_sku_dead_stock_v2
            WHERE {goods}
            GROUP BY 1
            HAVING COUNT(*) >= ?
            -- No LIMIT here, but the result is a list the page renders in
            -- order, so two brands with equal cost basis must not swap
            -- between engines. Column 1 is the brand, the group key.
            ORDER BY cost_basis DESC, 1
        """, [min_skus])

        result = []
        for r in rows:
            (brand, sku_count, frozen_skus, units, cost_basis, sale_value,
             revenue_90d, qty_sold_90d, gross_profit) = r
            cost_basis = float(cost_basis or 0)
            sale_value = float(sale_value or 0)
            revenue_90d = float(revenue_90d or 0)
            gross_profit = float(gross_profit or 0)

            # Days to rotate at current 90d sales pace (cost_basis terms)
            cogs_90d = revenue_90d * (cost_basis / sale_value) if sale_value > 0 else 0
            rotation_days = (cost_basis / (cogs_90d / 90.0)) if cogs_90d > 0 else None
            gmroi = (gross_profit / cost_basis) if cost_basis > 0 else None

            health = stock_cost.rotation_health(rotation_days)

            result.append({
                "brand": brand,
                "skuCount": sku_count,
                "frozenSkus": frozen_skus or 0,
                "frozenShare": (frozen_skus / sku_count) if sku_count else 0,
                "units": units or 0,
                "costBasis": cost_basis,
                "saleValue": sale_value,
                "revenue90d": revenue_90d,
                "qtySold90d": qty_sold_90d or 0,
                "annualGrossProfit": gross_profit,
                "rotationDays": int(rotation_days) if rotation_days is not None else None,
                "gmroi": gmroi,
                "health": health,
            })
        return result if shows_cost else stock_cost.brands_without_cost(result)

    async def get_recommended_actions(self, limit: int = 50) -> List[Dict[str, Any]]:
        """Get recommended actions for dead stock using Layer 4 view.

        Returns:
            List of items with recommended actions
        """
        items = await self._inventory_rows("""
            SELECT * FROM {views}v_recommended_actions
            WHERE action IS NOT NULL AND {goods}
            -- The view sorts by value, but this LIMIT decides *which* rows
            -- come back, and an outer SELECT is not obliged to honour a view's
            -- ORDER BY. `offer_id` breaks ties so the cut is reproducible.
            ORDER BY value DESC, offer_id
            LIMIT ?
        """, [limit])

        return [
            {
                "offerId": row[0],
                "sku": row[1],
                "name": row[2],
                "brand": row[3],
                "categoryName": row[4],
                "units": row[5],
                "value": float(row[6] or 0),
                "daysSinceSale": row[7],
                "daysInStock": row[8],
                "status": row[9],
                "action": row[10],
            }
            for row in items
        ]

    async def get_restock_alerts(self, limit: int = 50) -> List[Dict[str, Any]]:
        """Get low stock alerts using Layer 4 view.

        Returns:
            List of items that need restocking
        """
        items = await self._inventory_rows("""
            SELECT * FROM {views}v_restock_alerts
            WHERE alert_level IS NOT NULL AND {goods}
            ORDER BY units_left, offer_id
            LIMIT ?
        """, [limit])

        return [
            {
                "offerId": row[0],
                "sku": row[1],
                "name": row[2],
                "brand": row[3],
                "unitsLeft": row[4],
                "daysSinceSale": row[5],
                "alertLevel": row[6],
            }
            for row in items
        ]

    async def get_restock(
        self, lead_time: int = restock.DEFAULT_LEAD_TIME, *, shows_profit: bool,
    ) -> Dict[str, Any]:
        """«Дозаказ»: every product with stock now or a paid sale within a
        year, how long its stock lasts, what to order for ``lead_time`` days
        of delivery and the money at stake (`core.restock`). The profit is
        left out unless ``shows_profit``.

        The standing «больше не закупаем» marks (`core.purchase_stops`) are
        read in the same batch, on the same connection: a stopped product
        carries its mark and has no order, and marks that cannot be read
        refuse the list with it — without them a stopped product would read
        as one to order."""
        rows, stop_rows = await self._inventory_batch(
            [(RESTOCK_SQL, ()), (purchase_stops.STANDING_SQL, ())])
        records = [dict(zip(restock.COLUMNS, row)) for row in rows]
        today = records[0]["today"] if records else datetime.now(_KYIV).date()
        stops = purchase_stops.from_rows(stop_rows)
        return restock.restock(records, today, lead_time=lead_time, shows_profit=shows_profit,
                               stop_of=restock.stop_reader(stops))


    async def get_warehouse_stocks(self) -> Dict[str, Any]:
        """The stock apart by warehouse, what the website is out of while the
        store has it, and what to bring to the store (`core.warehouse_stocks`)."""
        rows = await self._inventory_rows(warehouse_stocks.PAGE_SQL)
        return warehouse_stocks.answer(dict(zip(warehouse_stocks.COLUMNS, r)) for r in rows)

    # ─── Inventory Turnover & Optimal Stock ──────────────────────────────────

    async def get_inventory_turnover(
        self,
        days: int = 30,
        *,
        lead_time_days: int = 14,
        safety_multiplier: float = 1.5,
        buffer_days: int = 5,
        max_acceptable_days: int = 60,
        shows_cost: bool,
    ) -> Dict[str, Any]:
        """Compute inventory turnover KPIs, ABC analysis, sell-through, and excess stock.

        Runs multiple queries in a single connection and computes derived metrics
        in Python (DSI, turnover ratio, optimal stock model, frozen capital).
        The stock is the goods alone, without the gift certificates.

        The excess is the stock above the optimal days, and it comes twice:
        `excessValue` at sale price, against the revenue of those days, and
        `excessCost` at what was paid for it, against what the goods sold in
        those days had cost. The money tied up, and what storing it costs a
        year, are the second one: at sale price both counted the markup in.

        Args:
            days: Look-back period for revenue calculation (7-90)
            lead_time_days: Supplier lead time in days
            safety_multiplier: Safety stock multiplier on lead time (e.g. 1.5 = 50% buffer)
            buffer_days: Extra buffer days for customs/logistics
            max_acceptable_days: Max acceptable stock days (yellow/red boundary)
            shows_cost: The admin's answer. Anybody else's carries no figure
                computed from the purchase price (`core.stock_cost`).

        Returns:
            Dict with turnover, currentStock, kpis, optimal, excess,
            sellThrough, abc, and topExcess sections
        """
        (rev_rows, stock_rows, sold_rows, abc_rows, st_rows,
         excess_rows) = await self._inventory_batch(
            (
                # Q1: Revenue over period (all sales types combined).
                # `{gold_revenue_rollup}` is the hole that keeps this honest:
                # Postgres grains this table by source as well, so a bare SUM
                # there returns exactly twice the revenue.
                ("""
                    SELECT COALESCE(SUM(revenue), 0), COUNT(DISTINCT date)
                    FROM {gold_daily_revenue}
                    WHERE date >= {today} - INTERVAL '{days} days'
                      AND {gold_revenue_rollup}
                """, ()),
                # Q2: Current stock totals
                ("""
                    SELECT
                        COALESCE(SUM(GREATEST(0, quantity - reserve) * price), 0),
                        COALESCE(SUM(GREATEST(0, quantity - reserve) * COALESCE(purchased_price, 0)), 0),
                        COALESCE(SUM(GREATEST(0, quantity - reserve)), 0),
                        COUNT(*) FILTER (WHERE quantity > 0)
                    FROM {sku_inventory_status}
                    WHERE {goods}
                """, ()),
                # What the goods sold over the period had cost, a line's
                # purchase price found as on /margin.
                ("""
                    SELECT COALESCE(SUM(l.quantity * cost.purchased_price), 0)
                    FROM {order_lines} l
                    JOIN {sku_cost} cost ON cost.sku = l.sku
                    WHERE cost.purchased_price > 0
                      AND NOT l.is_return AND l.is_active_source
                      AND l.order_date >= {today} - INTERVAL '{days} days'
                      AND {goods_lines}
                """, ()),
                # Q3: ABC summary
                ("""
                    WITH {abc_of_goods}
                    SELECT abc_class, COUNT(*), SUM(available), SUM(available_value),
                           SUM(revenue_90d),
                           ROUND(100.0 * SUM(available_value)
                                 / NULLIF(SUM(SUM(available_value)) OVER (), 0), 1),
                           ROUND(100.0 * SUM(revenue_90d)
                                 / NULLIF(SUM(SUM(revenue_90d)) OVER (), 0), 1)
                    FROM abc
                    GROUP BY abc_class
                    ORDER BY 1
                """, ()),
                # Q4: Sell-through distribution
                ("""
                    SELECT
                        COUNT(*) FILTER (WHERE sell_through_rate_30d >= 20),
                        COUNT(*) FILTER (WHERE sell_through_rate_30d > 0 AND sell_through_rate_30d < 20),
                        COUNT(*) FILTER (WHERE sell_through_rate_30d = 0 AND available > 0),
                        AVG(sell_through_rate_30d) FILTER (WHERE sell_through_rate_30d > 0),
                        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY days_of_supply)
                            FILTER (WHERE days_of_supply IS NOT NULL)
                    FROM {views}v_sku_sell_through
                    WHERE {goods}
                """, ()),
                # Q5: Top excess SKUs (biggest capital traps)
                ("""
                    SELECT offer_id, sku, name, brand, category_name,
                           available, available_value, days_of_supply,
                           sell_through_rate_30d, avg_daily_sales, revenue_90d
                    FROM {views}v_sku_sell_through
                    WHERE (days_of_supply > 90 OR (avg_daily_sales = 0 AND available > 0))
                      AND {goods}
                    ORDER BY available_value DESC, offer_id
                    LIMIT 20
                """, ()),
            ),
            days=int(days),
        )
        rev = rev_rows[0]
        total_revenue = float(rev[0])
        actual_days = rev[1] or 1

        stock = stock_rows[0]
        stock_value_sale = float(stock[0])
        stock_value_cost = float(stock[1])
        stock_units = int(stock[2])
        active_skus = int(stock[3])
        cost_of_sold = float(sold_rows[0][0])

        st = st_rows[0]

        # ── Python computations ──────────────────────────────────────────────
        daily_revenue = total_revenue / actual_days if actual_days > 0 else 0
        monthly_revenue = daily_revenue * 30

        # Core KPIs
        dsi = round(stock_value_sale / daily_revenue, 1) if daily_revenue > 0 else 0
        turnover_ratio = round((daily_revenue * 365) / stock_value_sale, 2) if stock_value_sale > 0 else 0
        stock_to_sales = round(stock_value_sale / monthly_revenue, 2) if monthly_revenue > 0 else 0

        # Optimal stock model (params from API, defaults: 14d lead + 7d safety + 5d buffer = 26d)
        safety_days = round(lead_time_days * (safety_multiplier - 1))
        optimal_days = lead_time_days + safety_days + buffer_days

        optimal_value = daily_revenue * optimal_days
        max_acceptable_value = daily_revenue * max_acceptable_days

        # Excess / frozen capital: at sale price, and at what was paid for it
        excess_value = max(0, stock_value_sale - optimal_value)
        excess_cost = max(0, stock_value_cost - cost_of_sold / actual_days * optimal_days)

        # ABC dict
        abc_dict: Dict[str, Any] = {}
        c_stock_pct = 0.0
        c_revenue_pct = 0.0
        for row in abc_rows:
            cls = row[0]  # abc_class
            entry = {
                "skuCount": int(row[1]),
                "totalUnits": int(row[2] or 0),
                "stockValue": float(row[3] or 0),
                "revenue": float(row[4] or 0),
                "stockPct": float(row[5] or 0),
                "revenuePct": float(row[6] or 0),
            }
            abc_dict[cls] = entry
            if cls == "C":
                c_stock_pct = entry["stockPct"]
                c_revenue_pct = entry["revenuePct"]

        imbalance_score = round(c_stock_pct / c_revenue_pct, 2) if c_revenue_pct > 0 else 0

        # Top excess list
        top_excess = [
            {
                "offerId": r[0],
                "sku": r[1],
                "name": r[2],
                "brand": r[3],
                "categoryName": r[4],
                "units": int(r[5] or 0),
                "value": float(r[6] or 0),
                "daysOfSupply": int(r[7]) if r[7] is not None else None,
                "sellThroughRate": float(r[8] or 0),
                "avgDailySales": float(r[9] or 0),
                "revenue90d": float(r[10] or 0),
            }
            for r in excess_rows
        ]

        answer = {
            "turnover": {
                "periodDays": days,
                "totalRevenue": round(total_revenue, 2),
                "actualDays": actual_days,
                "dailyRevenue": round(daily_revenue, 2),
                "monthlyRevenue": round(monthly_revenue, 2),
            },
            "currentStock": {
                "valueSale": round(stock_value_sale, 2),
                "valueCost": round(stock_value_cost, 2),
                "units": stock_units,
                "activeSkus": active_skus,
            },
            "kpis": {
                "dsi": dsi,
                "turnoverRatio": turnover_ratio,
                "stockToSales": stock_to_sales,
                "benchmarks": {
                    "dsi": [60, 90],
                    "turnoverRatio": [4, 6],
                    "stockToSales": [1.0, 2.5],
                },
            },
            "optimal": {
                "leadTimeDays": lead_time_days,
                "safetyDays": safety_days,
                "bufferDays": buffer_days,
                "totalDays": optimal_days,
                "totalValue": round(optimal_value, 2),
                "maxAcceptableDays": max_acceptable_days,
                "maxAcceptableValue": round(max_acceptable_value, 2),
            },
            "excess": {
                "excessValue": round(excess_value, 2),
                "excessCost": round(excess_cost, 2),
                "carryingCostAnnual": round(excess_cost * CARRYING_RATE, 2),
            },
            "sellThrough": {
                "fastMovers": int(st[0] or 0),
                "slowMovers": int(st[1] or 0),
                "zeroVelocity": int(st[2] or 0),
                "avgSellThroughRate": round(float(st[3] or 0), 1),
                "medianDaysOfSupply": round(float(st[4] or 0), 0) if st[4] is not None else None,
            },
            "abc": {
                "A": abc_dict.get("A", {"skuCount": 0, "totalUnits": 0, "stockValue": 0, "revenue": 0, "stockPct": 0, "revenuePct": 0}),
                "B": abc_dict.get("B", {"skuCount": 0, "totalUnits": 0, "stockValue": 0, "revenue": 0, "stockPct": 0, "revenuePct": 0}),
                "C": abc_dict.get("C", {"skuCount": 0, "totalUnits": 0, "stockValue": 0, "revenue": 0, "stockPct": 0, "revenuePct": 0}),
                "imbalanceScore": imbalance_score,
            },
            "topExcess": top_excess,
        }
        return answer if shows_cost else stock_cost.turnover_without_cost(answer)

    async def get_abc_skus(self, abc_class: str, limit: int = 50) -> List[Dict[str, Any]]:
        """Get SKUs for a specific ABC class, sorted by revenue descending."""
        rows = await self._inventory_rows("""
            WITH {abc_of_goods}
            SELECT offer_id, sku, name, brand, category_name,
                   available, available_value, price,
                   revenue_90d, qty_sold_90d
            FROM abc
            WHERE abc_class = ?
            -- Class C is mostly SKUs with no revenue at all, so without a
            -- tiebreak this LIMIT cuts through a tie group and returns a
            -- different five on every engine and every plan change.
            ORDER BY revenue_90d DESC, offer_id
            LIMIT ?
        """, [abc_class, limit])

        return [
            {
                "offerId": r[0],
                "sku": r[1],
                "name": r[2],
                "brand": r[3],
                "categoryName": r[4],
                "units": int(r[5] or 0),
                "value": float(r[6] or 0),
                "price": float(r[7] or 0),
                "revenue90d": float(r[8] or 0),
                "qtySold90d": int(r[9] or 0),
            }
            for r in rows
        ]

    # ─── Revenue Predictions ─────────────────────────────────────────────────
