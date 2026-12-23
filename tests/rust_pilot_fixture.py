"""A Gold the Rust pilot is compared on, built the way production builds it.

FROZEN: `tests/integration/golden/rust_trend.json.xz` holds what the app
answered on these very orders, and it cannot be recorded again. One order more
would move its answers.

Shared by the pilot's harness (`tests/integration/test_rust_pilot_trend.py`)
and its benchmark (`rust/bench/bench.sh`, which runs this module). Orders land
in `bronze.orders`; `core.pg_silver.rebuild_silver` and then
`core.pg_gold.rebuild_gold` — production's own derivations — decide each
order's Kyiv day, its sales type, whether it is a return, and its Gold cell.
Nothing here computes a date or a sum the endpoint reads, so a Kyiv midnight
is placed by production's SQL, not by this file.

About forty thousand orders from December 2023 to January 2027, deterministic:
every source including the retired (3) and the exhibition (5), all four sales
types, returns by status group and by status alone, days with no orders at
all, and orders one second either side of every Kyiv midnight that a clock
change or a year end makes interesting.

And what the header's filters read, all invented: a category tree, products
with brands in either case and in three scripts, blank and absent, the order
lines that name them, and promocodes on some orders. They come from a
generator of their own, after the orders, so the orders and the Gold built
from them are the ones the harness was proven on before the filters.

Only for a throwaway database: it empties the six tables it writes.
"""
from __future__ import annotations

import asyncio
import os
import random
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Dict, List, Optional, Sequence, Tuple
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

from core.duckdb_constants import B2B_MANAGER_ID, RETAIL_MANAGER_IDS

KYIV = ZoneInfo("Europe/Kyiv")

TABLES = ("gold.daily_revenue", "silver.orders", "bronze.orders", "bronze.order_products",
          "bronze.products", "bronze.categories")
COLUMNS = ("id", "source_id", "status_id", "status_group_id", "grand_total",
           "ordered_at", "created_at", "updated_at", "buyer_id", "manager_id")

# ─── What the header's filters read ──────────────────────────────────────────
#
# (id, name, parent_id): a tree three deep under Face, a root nothing hangs
# off, and a category whose parent the table does not hold.
CATEGORIES: Tuple[Tuple[int, str, Optional[int]], ...] = (
    (1, "Face", None), (2, "Hair", None), (3, "Body", None), (4, "Empty", None),
    (11, "Cleansers", 1), (12, "Serums", 1), (111, "Foams", 11), (21, "Shampoo", 2),
    (31, "Orphan", 99),
)
# Where products hang: never on Empty (4), and some on no category at all.
PRODUCT_CATEGORIES = (1, 11, 12, 111, 2, 21, 3, 31, None)
# One spelling of a brand in either case, two more scripts, the characters
# the validator allows, and the three spellings of none.
BRANDS = ("BrandA", "branda", "BrandB", "Бренд Ц", "한국브랜드", "O'Brand & Co.", " ", "", None)
PRODUCT_COUNT = 60
# Ids a line may name that the catalogue does not hold.
MISSING_PRODUCTS = (61, 62)
PROMOCODES = ("SALE", "sale", "Sale10", "ЗНИЖКА", " VIP ", "")
LINE_COLUMNS = ("id", "order_id", "product_id", "name", "quantity", "price_sold")
PRODUCT_COLUMNS = ("id", "name", "category_id", "brand", "sku", "price")


def build_catalogue() -> List[Tuple]:
    """The products: each brand in turn, each place in the tree in turn."""
    return [(i, f"Product {i}", PRODUCT_CATEGORIES[i % len(PRODUCT_CATEGORIES)],
             BRANDS[i % len(BRANDS)], f"SKU-{i:03d}", Decimal(100 + i))
            for i in range(1, PRODUCT_COUNT + 1)]


def build_lines(orders: Sequence[Row], seed: int = 20261203) -> List[Tuple]:
    """Up to four lines an order, some with no product or one the catalogue
    lacks; ids as KeyCRM's landing makes them, `order_id * 1000 + position`."""
    rng = random.Random(seed)
    lines = []
    for order in orders:
        for position in range(rng.choice((0, 1, 1, 1, 2, 2, 3, 4))):
            roll = rng.random()
            product = (None if roll < 0.06 else rng.choice(MISSING_PRODUCTS) if roll < 0.08
                       else rng.randint(1, PRODUCT_COUNT))
            lines.append((order[0] * 1000 + position, order[0], product, f"Line {position}",
                          rng.randint(1, 3), Decimal(rng.randint(100, 400_000)) / 100))
    return lines


def build_promocodes(orders: Sequence[Row], seed: int = 20261204) -> List[Tuple[int, str]]:
    """`(order id, promocode)` for about one order in six."""
    rng = random.Random(seed)
    return [(order[0], rng.choice(PROMOCODES)) for order in orders if rng.random() < 0.16]

FIRST_DAY = date(2023, 12, 1)
LAST_DAY = date(2027, 1, 31)

# Weighted the way the shop is: Instagram and the website carry most of it.
SOURCES = (1, 1, 1, 1, 2, 2, 4, 4, 4, 3, 5, 7)
# A manager decides `sales_type` (`silver_sales_type_case`): none is retail,
# the wholesale manager is b2b, a retail-list manager is retail, anyone else
# is internal. Source 5 is exhibition whoever sold it.
INTERNAL_MANAGER = 7
assert INTERNAL_MANAGER not in RETAIL_MANAGER_IDS and INTERNAL_MANAGER != B2B_MANAGER_ID
MANAGERS = (None, B2B_MANAGER_ID, RETAIL_MANAGER_IDS[0], INTERNAL_MANAGER)
MANAGER_WEIGHTS = (70, 8, 14, 8)

# One second either side of the midnights worth testing, and the Kyiv day
# production's Silver must put each on. EEST is UTC+3, EET is UTC+2.
BOUNDARY_ORDERS: Tuple[Tuple[str, date], ...] = (
    ("2025-10-25T20:59:59+00:00", date(2025, 10, 25)),  # 23:59:59 EEST
    ("2025-10-25T21:00:00+00:00", date(2025, 10, 26)),  # the 25-hour day begins
    ("2025-10-26T21:59:59+00:00", date(2025, 10, 26)),  # 23:59:59 EET
    ("2025-10-26T22:00:00+00:00", date(2025, 10, 27)),
    ("2026-03-28T21:59:59+00:00", date(2026, 3, 28)),   # 23:59:59 EET
    ("2026-03-28T22:00:00+00:00", date(2026, 3, 29)),   # the 23-hour day begins
    ("2026-03-29T20:59:59+00:00", date(2026, 3, 29)),   # 23:59:59 EEST
    ("2026-03-29T21:00:00+00:00", date(2026, 3, 30)),
    ("2026-10-24T20:59:59+00:00", date(2026, 10, 24)),
    ("2026-10-24T21:00:00+00:00", date(2026, 10, 25)),
    ("2026-10-25T21:59:59+00:00", date(2026, 10, 25)),
    ("2026-10-25T22:00:00+00:00", date(2026, 10, 26)),
    ("2026-12-31T21:59:59+00:00", date(2026, 12, 31)),
    ("2026-12-31T22:00:00+00:00", date(2027, 1, 1)),
)
BOUNDARY_ID_BASE = 9_000_000

Row = Tuple[int, int, int, Optional[int], Decimal, datetime, datetime, datetime,
            int, Optional[int]]


def _kyiv_midnight(day: date) -> datetime:
    return datetime.combine(day, time(0), KYIV).astimezone(timezone.utc)


def build_orders(seed: int = 20261021, per_day: int = 40) -> List[Row]:
    rng = random.Random(seed)
    rows: List[Row] = []
    order_id = 1
    day = FIRST_DAY
    while day <= LAST_DAY:
        start, end = _kyiv_midnight(day), _kyiv_midnight(day + timedelta(days=1))
        # 23, 24 or 25 hours: the clock-change days are not 86 400 seconds.
        span = int((end - start).total_seconds())
        count = 0 if rng.random() < 0.12 else rng.randint(0, 2 * per_day)
        for _ in range(count):
            at = start + timedelta(seconds=rng.randrange(span))
            manager = rng.choices(MANAGERS, weights=MANAGER_WEIGHTS)[0]
            cents = (rng.randint(1_000_000, 30_000_000) if manager == B2B_MANAGER_ID
                     else rng.randint(5_000, 900_000))
            if rng.random() < 0.06:
                # A return: by KeyCRM's group, or by status alone on the rows
                # synced before the group existed.
                status, group = 19, (6 if rng.random() < 0.7 else None)
            else:
                status, group = rng.choice((1, 12, 20)), rng.choice((None, 1, 2, 4))
            rows.append((order_id, rng.choice(SOURCES), status, group,
                         Decimal(cents) / 100, at, at, at, rng.randint(1, 4000), manager))
            order_id += 1
        day += timedelta(days=1)
    for i, (instant, _day) in enumerate(BOUNDARY_ORDERS):
        at = datetime.fromisoformat(instant)
        rows.append((BOUNDARY_ID_BASE + i, 1, 1, None, Decimal("1111.11"), at, at, at,
                     4001 + i, None))
    return rows


async def seed(pool, orders: Optional[Sequence[Row]] = None) -> Dict[str, object]:
    """Empty the six tables, land the orders, their promocodes and lines and
    the catalogue, derive Silver and Gold."""
    from core.pg_gold import rebuild_gold
    from core.pg_silver import rebuild_silver

    rows = list(build_orders() if orders is None else orders)
    lines, products, promocodes = build_lines(rows), build_catalogue(), build_promocodes(rows)
    async with pool.acquire() as conn:
        for table in TABLES:
            await conn.execute(f"DELETE FROM {table}")
        await conn.copy_records_to_table(
            "orders", schema_name="bronze", columns=COLUMNS, records=rows)
        await conn.execute(
            "UPDATE bronze.orders o SET promocode = p.code"
            " FROM unnest($1::int[], $2::text[]) AS p(id, code) WHERE o.id = p.id",
            [i for i, _ in promocodes], [c for _, c in promocodes])
        await conn.copy_records_to_table(
            "order_products", schema_name="bronze", columns=LINE_COLUMNS, records=lines)
        await conn.copy_records_to_table(
            "products", schema_name="bronze", columns=PRODUCT_COLUMNS, records=products)
        await conn.copy_records_to_table(
            "categories", schema_name="bronze", columns=("id", "name", "parent_id"),
            records=CATEGORIES)
    # The two-engine tests' arrangement: the derivations ask the global pool
    # for the schema revision, and the caller's pool is the one to use.
    with patch("core.pg.require_revision", new=AsyncMock()):
        silver = await rebuild_silver(pool=pool)
        gold = await rebuild_gold(pool=pool)
    return {"orders": len(rows), "lines": len(lines), "promocodes": len(promocodes),
            "silver": silver, "gold": gold}


async def boundary_days(pool) -> Dict[int, date]:
    """The Kyiv day production's Silver gave each boundary order."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, order_date FROM silver.orders WHERE id >= $1 ORDER BY id",
            BOUNDARY_ID_BASE)
    return {r["id"]: r["order_date"] for r in rows}


async def clear(pool) -> None:
    async with pool.acquire() as conn:
        for table in TABLES:
            await conn.execute(f"DELETE FROM {table}")


async def _main() -> None:
    import asyncpg

    pool = await asyncpg.create_pool(os.environ["KS_PG_DSN"], min_size=1, max_size=2)
    try:
        print(await seed(pool))
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(_main())
