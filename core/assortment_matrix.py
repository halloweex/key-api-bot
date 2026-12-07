"""The assortment matrices: which products the shop earns on, and which bring it customers.

Two lists the owner asked for in December 2026, to watch stock and purchasing
by what a product does for the shop rather than by what it earned last week.
They are shown on /inventory's «Дозаказ» as a filter and a tag on its rows;
this module only says who is in which (`GET /api/assortment/matrix`).

**The profit core** (`profit_core`) — what the shop earns on. Over the last
`WINDOW_MONTHS` full Kyiv months a product is in it when:

1. it is among the products that together make `PROFIT_SHARE` of retail gross
   profit, ranked from the top. Retail is the sales types `retail` and
   `offline` (the website, Instagram, Telegram and the shop); wholesale and
   internal orders are not, because wholesale arrives in large one-off orders
   and would decide the shop's core. Profit is a line's amount less its
   quantity at today's average purchase price of the product's offers;
2. it sold at retail in every month it was in the catalogue but at most
   `MAX_EMPTY_MONTHS`, and in no fewer than `MIN_SALE_MONTHS`: two empty
   months are forgiven, because an empty month is usually our own stockout;
3. it has been in the catalogue at least `MIN_PRESENT_MONTHS` months, by the
   first month any of its offers was seen; new products have their own list;
4. it is not sunscreen (`SEASONAL_WORDS`): that is seasonal, planned apart.

**The traffic matrix** (`traffic`) — what brings new customers. A new customer
is one whose first non-return retail or offline order falls in the window. The
products of those first orders are ranked by how many new customers each was
in, and a product is in the matrix when the ones ranked above it reached fewer
than `TRAFFIC_COVERAGE` of the new customers — the smallest list half of them
came with — and it brought new customers in at least `TRAFFIC_MIN_MONTHS` of
the months, so a one-off promotion is not traffic. Sunscreen stays in this
one: it is traffic in season.

A product may be in both. Testers, gift certificates, ₴1 gifts and items
marked not for sale are in neither, by `core.stock_margin.kind_of` and
`NOT_FOR_SALE_WORDS`. Nor is a good marked as no longer bought
(`core/purchase_stops.py`, by product or by brand): the matrices are what the
shop will keep buying, so its profit is out of the core's total as well, and
the new customers who came with it still count among the new customers. **Names are judged here, in Python**: the production
database's ctype is C, where `~*` and `lower()` leave Cyrillic as it is, so a
pattern for «сонцезах» in SQL would not see «Сонцезахисний» — which is how a
tinted sunscreen once got into a hand-made list of the core.

**Computed on request, not stored.** Membership has no table yet, so there are
no manual pins, no history, and no exit rule (a member leaving only after two
failing months while in stock); that is the second stage, with a revision of
its own. The one hand-made input is the mark that a good is no longer bought. Until then a product out of stock long enough to lose its profit
leaves the core by the rule, and the «Дозаказ» page's group of products long
gone but sold well is where it still shows. Both queries read full months that
are over, so the answer moves only when a month ends or an order inside the
window is corrected; nothing is cached (see "Caching" in `.claude/CLAUDE.md`).

Read from Postgres only. A failed read is the 503 naming `inventory`, the tab
the matrices are shown on (`read_fallback.refuse`).
"""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from core import purchase_stops, read_fallback
from core.stock_margin import GOODS, kind_of

KYIV = ZoneInfo("Europe/Kyiv")

PROFIT_CORE, TRAFFIC = "profit_core", "traffic"
ROLES = (PROFIT_CORE, TRAFFIC)

WINDOW_MONTHS = 6
PROFIT_SHARE = Decimal("0.80")
MAX_EMPTY_MONTHS = 2
MIN_SALE_MONTHS = 3
MIN_PRESENT_MONTHS = 3
TRAFFIC_COVERAGE = 0.5
TRAFFIC_MIN_MONTHS = 4

SEASONAL_WORDS = ("sun", "spf", "сонцезах")
NOT_FOR_SALE_WORDS = ("не для продажу", "пробник")

# One row per product in the catalogue: its name, price and first month, and
# its retail months and gross profit inside the window [start, end).
FACTS_SQL = """
WITH cost AS (
    SELECT o.product_id, AVG(NULLIF(os.purchased_price, 0)) AS cost
    FROM bronze.offers o
    JOIN bronze.offer_stocks os ON os.id = o.id
    GROUP BY o.product_id
), catalogue AS (
    SELECT product_id, MIN(name) AS name, MAX(price) AS price,
           MIN(first_seen_at) AS first_seen, MIN(brand) AS brand
    FROM app.sku_inventory_status
    GROUP BY product_id
), months AS (
    SELECT l.product_id, date_trunc('month', l.order_date)::date AS month,
           SUM(l.quantity) AS units,
           SUM(l.line_amount - l.quantity * c.cost) AS gp
    FROM silver.order_lines l
    JOIN cost c ON c.product_id = l.product_id
    WHERE NOT l.is_return AND l.is_active_source
      AND l.sales_type IN ('retail', 'offline') AND l.price_sold > 1
      AND l.order_date >= ? AND l.order_date < ?
    GROUP BY l.product_id, date_trunc('month', l.order_date)
)
SELECT c.product_id, c.name, c.price, c.first_seen,
       COUNT(m.month) FILTER (WHERE m.units > 0) AS sale_months,
       COALESCE(SUM(m.gp), 0) AS retail_gp, c.brand
FROM catalogue c
LEFT JOIN months m ON m.product_id = c.product_id
GROUP BY c.product_id, c.name, c.price, c.first_seen, c.brand
"""

# Every new customer of the window [start, end) — the first non-return retail
# or offline order is in it — with each paid product of that order, and the
# order's month. A first order of free items only is one row with no product:
# its customer is still a new customer.
FIRST_ORDERS_SQL = """
WITH first_orders AS (
    SELECT DISTINCT ON (buyer_id) buyer_id, id AS order_id, order_date
    FROM silver.orders
    WHERE NOT is_return AND is_active_source
      AND sales_type IN ('retail', 'offline') AND buyer_id IS NOT NULL
    ORDER BY buyer_id, order_date, id
)
SELECT f.buyer_id, l.product_id, date_trunc('month', f.order_date)::date AS month
FROM first_orders f
LEFT JOIN silver.order_lines l ON l.order_id = f.order_id AND l.price_sold > 1
WHERE f.order_date >= ? AND f.order_date < ?
"""


def kyiv_today(now: Optional[datetime] = None) -> date:
    """Today in Kyiv, whatever the process's own timezone."""
    return (now or datetime.now(KYIV)).astimezone(KYIV).date()


def window(today: date) -> Tuple[date, date]:
    """The last `WINDOW_MONTHS` full months before today's, as [start, end)."""
    end = today.replace(day=1)
    index = end.year * 12 + end.month - 1 - WINDOW_MONTHS
    return date(index // 12, index % 12 + 1, 1), end


def months_present(first_seen: Optional[date], end: date) -> int:
    """The months of the window the product was in the catalogue.

    Its first month counts whole, and a product seen before the window — or
    never stamped — was there all along."""
    if first_seen is None:
        return WINDOW_MONTHS
    months = (end.year * 12 + end.month) - (first_seen.year * 12 + first_seen.month)
    return max(0, min(WINDOW_MONTHS, months))


def name_counts(name: Optional[str]) -> bool:
    """Not a tester, a certificate or an item marked not for sale, by name."""
    if kind_of(name, None) != GOODS:
        return False
    lowered = (name or "").lower()
    return not any(word in lowered for word in NOT_FOR_SALE_WORDS)


def seasonal(name: Optional[str]) -> bool:
    lowered = (name or "").lower()
    return any(word in lowered for word in SEASONAL_WORDS)


@dataclass(frozen=True)
class ProductFacts:
    product_id: int
    name: str
    price: Optional[Decimal]
    first_seen: Optional[date]
    sale_months: int       # months of the window with retail sales
    retail_gp: Decimal     # retail gross profit over the window
    brand: Optional[str] = None


def facts_from_rows(rows: Iterable[Sequence[Any]]) -> List[ProductFacts]:
    """`FACTS_SQL`'s rows, in its column order."""
    return [
        ProductFacts(
            product_id=int(r[0]), name=r[1] or "",
            price=Decimal(str(r[2])) if r[2] is not None else None,
            first_seen=r[3], sale_months=int(r[4] or 0),
            retail_gp=Decimal(str(r[5] or 0)), brand=r[6],
        )
        for r in rows
    ]


def profit_core(facts: Iterable[ProductFacts], end: date) -> List[ProductFacts]:
    """The profit core, by the rule in the module's docstring, best first."""
    ranked = sorted(
        (f for f in facts
         if f.retail_gp > 0 and name_counts(f.name)
         and f.price is not None and f.price > 1),
        key=lambda f: (-f.retail_gp, f.product_id),
    )
    total = sum((f.retail_gp for f in ranked), Decimal(0))
    members: List[ProductFacts] = []
    running = Decimal(0)
    for f in ranked:
        running += f.retail_gp
        if running / total > PROFIT_SHARE:
            break
        present = months_present(f.first_seen, end)
        needed = max(present - MAX_EMPTY_MONTHS, MIN_SALE_MONTHS)
        if present >= MIN_PRESENT_MONTHS and f.sale_months >= needed and not seasonal(f.name):
            members.append(f)
    return members


@dataclass(frozen=True)
class NewCustomers:
    total: int                          # every new customer of the window
    by_product: Dict[int, int]          # how many of them each product's first orders held
    months_by_product: Dict[int, int]   # in how many months each product brought one
    members: Tuple[int, ...]            # the traffic matrix, by rank


def traffic(rows: Iterable[Sequence[Any]], names: Mapping[int, str]) -> NewCustomers:
    """The traffic matrix from `FIRST_ORDERS_SQL`'s rows.

    A product the catalogue does not know, or one that is not goods, is no
    product of a first order here; its customer still counts as new."""
    everyone: set = set()
    buyers: Dict[int, set] = defaultdict(set)
    months: Dict[int, set] = defaultdict(set)
    for buyer, product_id, month in rows:
        everyone.add(buyer)
        if product_id is None or product_id not in names or not name_counts(names[product_id]):
            continue
        buyers[product_id].add(buyer)
        months[product_id].add(month)

    ranked = sorted(buyers, key=lambda p: (-len(buyers[p]), p))
    rank = {p: i for i, p in enumerate(ranked)}
    best: Dict[Any, int] = {}
    for product_id, held in buyers.items():
        for buyer in held:
            if rank[product_id] < best.get(buyer, len(ranked)):
                best[buyer] = rank[product_id]
    first_reached_at = Counter(best.values())

    members: List[int] = []
    reached = 0
    for position, product_id in enumerate(ranked):
        if reached < TRAFFIC_COVERAGE * len(everyone) and len(months[product_id]) >= TRAFFIC_MIN_MONTHS:
            members.append(product_id)
        reached += first_reached_at.get(position, 0)

    return NewCustomers(
        total=len(everyone),
        by_product={p: len(b) for p, b in buyers.items()},
        months_by_product={p: len(m) for p, m in months.items()},
        members=tuple(members),
    )


@dataclass(frozen=True)
class Member:
    """One product of either matrix, with the figures its roles give and
    None for the rest: the core's are its profit and its months, the traffic
    matrix's its new customers and its months."""
    product_id: int
    roles: Tuple[str, ...]
    retail_gp_month: Optional[float]    # profit core: retail gross profit a month
    core_months: Optional[int]          # profit core: months with retail sales
    core_months_of: Optional[int]       # profit core: the window's months it was in the catalogue
    new_customers: Optional[int]        # traffic: new customers whose first order held it
    new_share: Optional[float]          # traffic: their share of all the window's new customers
    new_months: Optional[int]           # traffic: months it brought new customers in


@dataclass(frozen=True)
class Matrices:
    as_of: date
    start: date
    end: date            # exclusive
    new_customers: int
    members: Tuple[Member, ...]

    def size(self, role: str) -> int:
        return sum(1 for m in self.members if role in m.roles)

    def as_json(self, *, include_profit: bool) -> Dict[str, Any]:
        """The answer of `GET /api/assortment/matrix`, the contract
        `AssortmentMatrixResponse` on the page reads.

        A member carries the figures its roles give and null for the rest,
        never a missing key: the profit core gives `retailGpMonth` and
        `coreMonths` of `coreMonthsOf` (the months it was in the catalogue,
        which the rule judges it by); the traffic matrix gives
        `newCustomers`, `newShare` (of all the window's new customers) and
        `newMonths` of `monthsOf`. `retailGpMonth` is profit, which this
        dashboard shows to admins alone (`gpMonth` on `/api/stocks/restock`
        is the same): anybody else gets null in its place."""
        return {
            "asOf": self.as_of.isoformat(),
            "monthsOf": WINDOW_MONTHS,
            "window": {"from": self.start.isoformat(),
                       "to": (self.end - timedelta(days=1)).isoformat()},
            "newCustomers": self.new_customers,
            "sizes": {role: self.size(role) for role in ROLES},
            "members": [
                {
                    "productId": m.product_id,
                    "roles": list(m.roles),
                    "retailGpMonth": m.retail_gp_month if include_profit else None,
                    "coreMonths": m.core_months,
                    "coreMonthsOf": m.core_months_of,
                    "newCustomers": m.new_customers,
                    "newShare": m.new_share,
                    "newMonths": m.new_months,
                }
                for m in self.members
            ],
        }


def build(today: date, facts_rows: Iterable[Sequence[Any]],
          first_order_rows: Iterable[Sequence[Any]],
          stop_rows: Iterable[Sequence[Any]] = ()) -> Matrices:
    """Both matrices from the queries' rows. A good a standing mark stops
    (`purchase_stops.STANDING_SQL`'s rows) is no product of either."""
    start, end = window(today)
    stops = purchase_stops.from_rows(stop_rows)
    facts = [f for f in facts_from_rows(facts_rows)
             if not stops.stopped(f.product_id, f.brand)]
    by_id = {f.product_id: f for f in facts}
    core = {f.product_id for f in profit_core(facts, end)}
    new = traffic(first_order_rows, {f.product_id: f.name for f in facts})
    on_traffic = set(new.members)

    members = []
    for product_id in sorted(core | on_traffic):
        f = by_id[product_id]
        in_core, brings = product_id in core, product_id in on_traffic
        # A traffic member was in a first order, so `new.total` is not 0.
        n_new = new.by_product[product_id] if brings else None
        members.append(Member(
            product_id=product_id,
            roles=tuple(r for r, held in ((PROFIT_CORE, in_core), (TRAFFIC, brings)) if held),
            retail_gp_month=round(float(f.retail_gp) / WINDOW_MONTHS, 2) if in_core else None,
            core_months=f.sale_months if in_core else None,
            core_months_of=months_present(f.first_seen, end) if in_core else None,
            new_customers=n_new,
            new_share=round(n_new / new.total, 4) if n_new is not None else None,
            new_months=new.months_by_product[product_id] if brings else None,
        ))
    return Matrices(as_of=today, start=start, end=end,
                    new_customers=new.total, members=tuple(members))


async def compute(today: Optional[date] = None) -> Matrices:
    """Both matrices as of `today` (Kyiv's, by default), from Postgres."""
    from core import pg_inventory_read

    today = today or kyiv_today()
    start, end = window(today)
    try:
        facts_rows, first_order_rows, stop_rows = await pg_inventory_read.fetch_many([
            (FACTS_SQL, (start, end)),
            (FIRST_ORDERS_SQL, (start, end)),
            (purchase_stops.STANDING_SQL, ()),
        ])
    except Exception as exc:  # noqa: BLE001 — every failure is the refusal
        raise read_fallback.refuse("inventory", exc)
    return build(today, facts_rows, first_order_rows, stop_rows)
