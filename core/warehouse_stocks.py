"""Stock by warehouse: what the main warehouse holds, and what stands in the
offline store.

KeyCRM's `offers/stocks` answers the sum over the warehouses; asked with
`filter[details]=true` it adds `warehouse`, one entry per warehouse. The
stock step (`core.sync_service`) asks once, hands the total to chain 1's
writer without that key, exactly as it was handed before, and hands the whole
answer here. So the total, its movements and its history do not depend on
anything in this module, and a failure here never holds the stock step: it is
stamped in `meta.mirror_state` (`STOCKS_TABLE`), which /api/health publishes
and the canary judges.

THE PAGE (`GET /api/stocks/warehouses`, «Дозаказ» on /inventory) reads
`answer`: the totals per warehouse and two lists.

* `onlineOut` — nothing available in the warehouse, something in the store,
  and it sold online (`retail`) in the last `SALES_DAYS` complete days. The
  website ships from the warehouse, so there it is out of stock.
* `toStore` — the store runs out within `STORE_LOW_DAYS` at its own pace and
  the warehouse has some. `move` fills the store to `STORE_TARGET_DAYS` (the
  owner's fourteen, 2026-12-23), never more than the warehouse has.

What to buy is not here: `core.restock` decides it on the sum, because a
supplier's batch serves both.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from core.stock_margin import GOODS, kind_of

logger = logging.getLogger(__name__)

# KeyCRM's «Офлайн», the offline store's own warehouse. Every other one counts
# as the warehouse the website ships from.
OFFLINE_WAREHOUSE_ID = 2

STOCKS_TABLE = "bronze.offer_warehouse_stocks"
HISTORY_TABLE = "app.offer_warehouse_history"

# What the stock step adds to its request.
DETAILS = {"filter[details]": "true"}

SALES_DAYS = 30
STORE_LOW_DAYS = 7
STORE_TARGET_DAYS = 14
# The step runs hourly; three missed runs and the page says the hour it shows.
MAX_AGE_S = 3 * 3600

_INT4 = 2**31 - 1


class BreakdownMissing(RuntimeError):
    """KeyCRM answered without a warehouse breakdown: the rows held stay."""


class WarehouseRow(NamedTuple):
    offer_id: int
    warehouse_id: int
    warehouse_name: Optional[str]
    quantity: int
    reserve: int


def _int(value: Any) -> Optional[int]:
    """An int4 as KeyCRM sends one, or None: `true` and text are not numbers."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if value != value or abs(value) > _INT4:
        return None
    return int(value)


def without_details(stocks: Sequence[Any]) -> List[Any]:
    """The answer as it was before the breakdown was asked for."""
    return [{k: v for k, v in s.items() if k != "warehouse"} if isinstance(s, dict) else s
            for s in stocks]


def rows_of(stocks: Sequence[Any]) -> List[WarehouseRow]:
    """One row per offer and warehouse. A malformed entry is left out and
    logged; an answer in which no offer names a warehouse raises, because
    replacing the table with nothing would read as an empty shop."""
    rows: Dict[Tuple[int, int], WarehouseRow] = {}
    skipped = off = 0
    for stock in stocks:
        if not isinstance(stock, dict):
            skipped += 1
            continue
        offer_id = _int(stock.get("id"))
        entries = stock.get("warehouse")
        if offer_id is None or not isinstance(entries, list):
            skipped += 1
            continue
        total = 0
        for entry in entries:
            entry = entry if isinstance(entry, dict) else {}
            warehouse_id = _int(entry.get("id"))
            quantity = _int(entry.get("quantity", 0))
            reserve = _int(entry.get("reserve", 0))
            if warehouse_id is None or quantity is None or reserve is None:
                skipped += 1
                continue
            name = entry.get("name")
            total += quantity
            rows[offer_id, warehouse_id] = WarehouseRow(
                offer_id, warehouse_id, name if isinstance(name, str) else None,
                quantity, reserve)
        off += total != (_int(stock.get("quantity", 0)) or 0)
    if not rows:
        raise BreakdownMissing(f"no warehouse named in {len(stocks)} offers")
    if skipped or off:
        logger.warning("Stock by warehouse: %s entries left out, %s offers whose "
                       "warehouses do not add up to KeyCRM's total", skipped, off)
    return list(rows.values())


async def land(stocks: Sequence[Any]) -> int:
    """Replace the breakdown and take the day's photograph if it is the day's
    first, in one transaction. Raises what it meets."""
    from core.pg import get_pool, require_revision
    from core.pg_landing import WATERMARK_OK_SQL

    rows = rows_of(stocks)
    pool = await get_pool()
    await require_revision()
    async with pool.acquire() as conn, conn.transaction():
        # Two syncs at once would both insert the same keys.
        await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", STOCKS_TABLE)
        await conn.execute(f"DELETE FROM {STOCKS_TABLE}")
        await conn.executemany(
            f"INSERT INTO {STOCKS_TABLE} "
            "(offer_id, warehouse_id, warehouse_name, quantity, reserve, fetched_at) "
            "VALUES ($1, $2, $3, $4, $5, now())", rows)
        await conn.execute(
            f"INSERT INTO {HISTORY_TABLE} (date, offer_id, warehouse_id, quantity, reserve) "
            "SELECT d.day, s.offer_id, s.warehouse_id, s.quantity, s.reserve "
            f"FROM {STOCKS_TABLE} s "
            "CROSS JOIN (SELECT (now() AT TIME ZONE 'Europe/Kyiv')::date AS day) d "
            "WHERE (s.quantity <> 0 OR s.reserve <> 0) "
            f"AND NOT EXISTS (SELECT 1 FROM {HISTORY_TABLE} h WHERE h.date = d.day)")
        await conn.execute(WATERMARK_OK_SQL, STOCKS_TABLE, len(rows))
    return len(rows)


async def land_quietly(stocks: Sequence[Any]) -> None:
    """`land` for the stock step: a failure is logged and stamped, and the
    step goes on. The next hourly sync replaces the table whole."""
    from core.pg_landing import _record_failure

    try:
        await land(stocks)
    except Exception as exc:  # noqa: BLE001 — stamped, published, retried hourly
        logger.error("Stock by warehouse not written: %s", exc, exc_info=True)
        await _record_failure(STOCKS_TABLE, type(exc).__name__)


# ─── The page ────────────────────────────────────────────────────────────────

COLUMNS: Tuple[str, ...] = (
    "product_id", "name", "brand", "price", "warehouse", "store",
    "retail", "offline", "fetched_at",
)

# One row per product. An offer the catalogue does not place under a product
# stands alone under a negative id: it counts in the totals and is in no list.
PAGE_SQL = f"""
WITH st AS (
    SELECT COALESCE(NULLIF(s.product_id, 0), -w.offer_id) AS product_id,
           MIN(s.name) AS name, MIN(s.brand) AS brand, MAX(s.price) AS price,
           COALESCE(SUM(GREATEST(w.quantity - w.reserve, 0))
               FILTER (WHERE w.warehouse_id <> {OFFLINE_WAREHOUSE_ID}), 0) AS warehouse,
           COALESCE(SUM(GREATEST(w.quantity - w.reserve, 0))
               FILTER (WHERE w.warehouse_id = {OFFLINE_WAREHOUSE_ID}), 0) AS store,
           MAX(w.fetched_at) AS fetched_at
    FROM {STOCKS_TABLE} w
    LEFT JOIN app.sku_inventory_status s ON s.offer_id = w.offer_id
    GROUP BY 1
),
sold AS (
    SELECT l.product_id,
           SUM(l.quantity) FILTER (WHERE l.sales_type = 'retail') AS retail,
           SUM(l.quantity) FILTER (WHERE l.sales_type = 'offline') AS offline
    FROM silver.order_lines l
    WHERE NOT l.is_return AND l.product_id IS NOT NULL
      AND l.order_date >= {{today}} - {SALES_DAYS} AND l.order_date < {{today}}
    GROUP BY 1
)
SELECT st.product_id, st.name, st.brand, st.price, st.warehouse, st.store,
       COALESCE(sold.retail, 0), COALESCE(sold.offline, 0), st.fetched_at
FROM st
LEFT JOIN sold USING (product_id)
ORDER BY st.product_id
"""


def to_move(store: int, warehouse: int, offline: int) -> Optional[int]:
    """How many to bring to the store, or None when it holds enough, does not
    sell the good, or the warehouse has none. `offline` is the store's units
    over `SALES_DAYS`; whole numbers throughout, so no float decides a unit."""
    if offline <= 0 or warehouse <= 0 or store * SALES_DAYS >= STORE_LOW_DAYS * offline:
        return None
    target = -(-STORE_TARGET_DAYS * offline // SALES_DAYS)
    return min(warehouse, target - store)


def answer(rows: Iterable[Mapping[str, Any]], *, now: Optional[datetime] = None) -> Dict[str, Any]:
    """The answer of `GET /api/stocks/warehouses`. `asOf` is null before the
    first sync has written the breakdown, and the page then shows nothing."""
    totals = {k: {"units": 0, "goods": 0} for k in ("all", "warehouse", "store")}
    online_out: List[Dict[str, Any]] = []
    to_store: List[Dict[str, Any]] = []
    fetched: Optional[datetime] = None
    for row in rows:
        warehouse, store = int(row["warehouse"]), int(row["store"])
        fetched = max(fetched or row["fetched_at"], row["fetched_at"])
        for key, units in (("all", warehouse + store), ("warehouse", warehouse), ("store", store)):
            totals[key]["units"] += units
            totals[key]["goods"] += units > 0
        price = None if row["price"] is None else float(row["price"])
        if row["product_id"] <= 0 or kind_of(row["name"], price) != GOODS:
            continue
        good = {"id": row["product_id"], "name": row["name"], "brand": row["brand"] or None,
                "warehouse": warehouse, "store": store}
        retail, offline = int(row["retail"]), int(row["offline"])
        if warehouse <= 0 < store and retail > 0:
            online_out.append({**good, "sold": retail})
        move = to_move(store, warehouse, offline)
        if move is not None:
            to_store.append({**good, "sold": offline, "move": move})
    for goods in (online_out, to_store):
        goods.sort(key=lambda g: (-g["sold"], g["id"]))
    age = (now or datetime.now(timezone.utc)) - fetched if fetched else timedelta(0)
    return {
        "asOf": fetched.isoformat() if fetched else None,
        "stale": age.total_seconds() > MAX_AGE_S,
        "rules": {"salesDays": SALES_DAYS, "storeLowDays": STORE_LOW_DAYS,
                  "storeTargetDays": STORE_TARGET_DAYS},
        "totals": totals,
        "onlineOut": online_out,
        "toStore": to_store,
    }
