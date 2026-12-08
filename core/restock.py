"""What to restock, per product: how long the stock lasts, what to order, and
the money at stake. The section «Дозаказ» of /inventory
(`GET /api/stocks/restock`).

The query (`core.repositories.inventory.RESTOCK_SQL`) returns one row per
product; everything a reader is told is decided here, where it is tested
without a database.

THE PACE. Units per day over the days the product had something to sell.
Counting calendar days instead charged a product for the weeks it sat at
zero: a strong seller out for most of the autumn read as a slow one, the
order came out small, and it ran out again. A day is out of stock when
nothing was available all day (the query reconstructs availability, quantity
less reserve, from `app.stock_movements`) and nothing left the shelf that
day. Two windows:

* the last ``RATE_WINDOW_DAYS`` complete days, when the product had
  something to sell on at least ``MIN_RATE_DAYS`` of them;
* otherwise the last ``LONG_WINDOW_DAYS``, so that ten days on the shelf
  between two long gaps are not the whole sample. Sunscreen keeps the short
  window: its half year reaches back into summer.

Days of a promotion in the calendar (`app.promotion_versions`, planned now)
are left out of both the units and the days, in the query: the pace is an
ordinary day's, and a promotion's extra demand is the calendar's to plan.
Never fewer than ``MIN_RATE_DAYS`` days in the denominator: three units in two
days is not a pace.

Two paces from the same days: everything that left the shelf (sales of every
kind, gifts, internal shipments: the shelf empties by all of them) for how
long the stock lasts and how much to order; paid sales alone (not a return,
a revenue source, not internal, above ₴1) for the money.

THE STATUS, for a lead time L in days:

* out      — nothing available, a paid sale within ``LONG_OUT_DAYS``;
* urgent   — runs out in fewer than L days: even ordered today, the batch
             comes after it is gone;
* soon     — runs out in fewer than L + ``SAFETY_DAYS`` + ``REVIEW_DAYS``;
* ok       — more than that, or nobody paid for it in the window (gifts and
             shipments emptied the shelf, a marketing decision, not a restock);
* long_out — nothing available and no paid sale for ``LONG_OUT_DAYS`` or more.
             A retired product and a forgotten restock look the same here, so
             the page says when it last sold and the owner decides. Among all
             goods only those that sold in ``LONG_OUT_MIN_MONTHS`` months of
             the last twelve and earned ``LONG_OUT_MIN_GP_MONTH`` a month are
             shown (``longOutShown``); a matrix shows every member.

THE ORDER. Enough for the lead time and ``TARGET_COVER_DAYS`` after the batch
arrives, less what is available now. A long-gone product has no pace, so its
order is the monthly units of the months it sold, over the last twelve.

THE MONEY. Gross profit = paid line amount − units × today's average purchase
price of the product's offers. A month is profit per unit × the paid pace ×
30: what the product earns while it is on the shelf. For a long-gone one, the
average of the months it sold. Profit is the admin role's only, like the
margin of the stock (`/api/stock-margin`): with the price beside it, it gives
away the purchase price.
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, List, Mapping, Optional
from zoneinfo import ZoneInfo

from core.stock_margin import GOODS, kind_of

if TYPE_CHECKING:
    from core.purchase_stops import Stops

RATE_WINDOW_DAYS = 90
LONG_WINDOW_DAYS = 180
MIN_RATE_DAYS = 30
LONG_OUT_DAYS = 60
LONG_OUT_MIN_MONTHS = 3
LONG_OUT_MIN_GP_MONTH = 5000
SAFETY_DAYS = 7
REVIEW_DAYS = 7
TARGET_COVER_DAYS = 30
DEFAULT_LEAD_TIME = 14
MAX_LEAD_TIME = 120
# A product without stock is listed while it sold within a year.
RECENT_SALE_DAYS = 365

OUT, URGENT, SOON, OK, LONG_OUT = "out", "urgent", "soon", "ok", "long_out"
ALERTS = (OUT, URGENT, SOON)
STATUSES = (OUT, URGENT, SOON, LONG_OUT, OK)

# The columns of `RESTOCK_SQL`, in order: the repository zips them with each
# row, and a test holds the two to each other.
COLUMNS: tuple[str, ...] = (
    "product_id", "name", "brand", "price", "cost", "available",
    "days90", "out90", "days180", "out180", "min_avail",
    "u90_all", "u180_all", "u90", "rev90", "gp90", "bu90",
    "u180", "rev180", "gp180",
    "gp12m", "rev12m", "u12m", "months12",
    "first_paid", "last_paid", "last_in", "today",
)

# Sun protection sells in spring and summer. Matched on the casefolded name,
# in Python: the production database's collation is C, where lower() and ~*
# leave Cyrillic alone. "Sungboon" and "Sunlit" are brands, not sun care.
_SEASONAL = re.compile(
    r"spf|sun[\s-]?(?:cream|screen|serum|stick|block|lotion|milk|essence|gel|cushion|spray|fluid|balm)"
    r"|сонцезах|солнцезащ"
)
# Gift sets and kits come and go: a long-gone one is not a forgotten restock.
_SET = re.compile(r"\bset\b|\bkit\b|набір|набор")


def is_seasonal(name: Optional[str]) -> bool:
    return bool(_SEASONAL.search((name or "").casefold()))


def is_set(name: Optional[str]) -> bool:
    return bool(_SET.search((name or "").casefold()))


def _f(v: Any) -> Optional[float]:
    if v is None or v == "":
        return None
    return float(v)


def _i(v: Any) -> int:
    return int(float(v)) if v not in (None, "") else 0


def _d(v: Any) -> Optional[date]:
    if v in (None, ""):
        return None
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10])


@dataclass(frozen=True)
class Pace:
    """A product's pace and the window it was read over."""
    window: int                 # RATE_WINDOW_DAYS or LONG_WINDOW_DAYS
    in_stock_days: int          # ordinary days of the window it had something to sell
    out_days_90: Optional[int]  # ordinary days of the last 90 with nothing; None when unknown
    rate_all: float             # units per day, everything that left the shelf
    rate_paid: float            # units per day, paid sales
    units_paid: int             # paid units in the window
    gp: Optional[float]         # paid profit in the window
    rev: Optional[float]        # paid revenue in the window


def pace(row: Mapping[str, Any]) -> Pace:
    """The pace over the days the product had something to sell.

    A stock history that does not add up (walking back from today it goes
    below zero, ``min_avail``) says nothing about which days were empty, so
    every ordinary day counts as a day on the shelf: the calendar pace.
    """
    trusted = not ((_f(row.get("min_avail")) or 0) < 0)
    out90 = _i(row.get("out90")) if trusted else 0
    out180 = _i(row.get("out180")) if trusted else 0
    in90 = _i(row.get("days90")) - out90
    if in90 >= MIN_RATE_DAYS or is_seasonal(row.get("name")):
        window, days = RATE_WINDOW_DAYS, in90
        units_all, units_paid = _i(row.get("u90_all")), _i(row.get("u90"))
        gp, rev = _f(row.get("gp90")), _f(row.get("rev90"))
    else:
        window, days = LONG_WINDOW_DAYS, _i(row.get("days180")) - out180
        units_all, units_paid = _i(row.get("u180_all")), _i(row.get("u180"))
        gp, rev = _f(row.get("gp180")), _f(row.get("rev180"))
    denominator = max(days, MIN_RATE_DAYS)
    return Pace(
        window=window,
        in_stock_days=max(days, 0),
        out_days_90=out90 if trusted else None,
        rate_all=max(units_all, 0) / denominator,
        rate_paid=max(units_paid, 0) / denominator,
        units_paid=units_paid,
        gp=gp,
        rev=rev,
    )


def status_of(available: int, rate: float, days_since_paid: Optional[int],
              lead_time: int) -> Optional[str]:
    """The product's status; None for one with no stock that never sold."""
    if available <= 0:
        if days_since_paid is None:
            return None
        return LONG_OUT if days_since_paid >= LONG_OUT_DAYS else OUT
    if rate <= 0:
        return OK
    cover = available / rate
    if cover < lead_time:
        return URGENT
    if cover < lead_time + SAFETY_DAYS + REVIEW_DAYS:
        return SOON
    return OK


def order_qty(rate: float, available: int, lead_time: int) -> Optional[int]:
    """Enough for the lead time and ``TARGET_COVER_DAYS`` after the batch."""
    if rate <= 0:
        return None
    return max(0, math.ceil(rate * (lead_time + TARGET_COVER_DAYS) - max(available, 0)))


def assess(row: Mapping[str, Any], today: date,
           lead_time: int = DEFAULT_LEAD_TIME) -> Optional[Dict[str, Any]]:
    """One product's verdict, or None when it is not listed: not goods (a
    certificate, a tester, a ₴1 giveaway), or no stock and no paid sale for a
    year."""
    name = row.get("name")
    price = _f(row.get("price"))
    if kind_of(name, price) != GOODS:
        return None
    available = _i(row.get("available"))
    last_paid = _d(row.get("last_paid"))
    days_since_paid = (today - last_paid).days if last_paid else None
    if available <= 0 and (days_since_paid is None or days_since_paid > RECENT_SALE_DAYS):
        return None

    p = pace(row)
    status = status_of(available, p.rate_all, days_since_paid, lead_time)
    if status is None:
        return None
    if status in (URGENT, SOON) and p.units_paid <= 0:
        # Nobody paid for it in the window: gifts and shipments emptied the
        # shelf, which is a marketing decision, not a restock alert.
        status = OK

    cost = _f(row.get("cost"))
    months12 = _i(row.get("months12"))
    if status == LONG_OUT:
        gp12m, rev12m, u12m = _f(row.get("gp12m")), _f(row.get("rev12m")), _i(row.get("u12m"))
        gp_month = gp12m / months12 if (months12 and gp12m is not None and cost is not None) else None
        rev_month = rev12m / months12 if (months12 and rev12m is not None) else None
        units_month = u12m / months12 if months12 else None
        qty = (math.ceil(units_month / 30 * (lead_time + TARGET_COVER_DAYS))
               if units_month else None)
    else:
        unit_gp = p.gp / p.units_paid if (p.units_paid > 0 and p.gp is not None and cost is not None) else None
        unit_rev = p.rev / p.units_paid if (p.units_paid > 0 and p.rev is not None) else None
        gp_month = unit_gp * p.rate_paid * 30 if unit_gp is not None else None
        rev_month = unit_rev * p.rate_paid * 30 if unit_rev is not None else None
        units_month = p.rate_all * 30
        qty = order_qty(p.rate_all, available, lead_time) if status in ALERTS else None

    if available <= 0:
        cover_days: Optional[float] = 0.0
    elif p.rate_all > 0:
        cover_days = available / p.rate_all
    else:
        cover_days = None
    u90, bu90 = _i(row.get("u90")), _i(row.get("bu90"))
    last_in = _d(row.get("last_in"))
    return {
        "id": _i(row.get("product_id")),
        "name": name,
        "brand": row.get("brand") or None,
        "price": price,
        "available": available,
        "status": status,
        "coverDays": cover_days,
        "orderQty": qty,
        "unitsMonth": units_month,
        "revMonth": rev_month,
        "gpMonth": gp_month,
        "noCost": cost is None,
        "wholesaleShare": (bu90 / u90 if u90 > 0 else None),
        "monthsSold12": months12,
        "lastPaid": last_paid.isoformat() if last_paid else None,
        "lastIn": last_in.isoformat() if last_in else None,
        "outDays90": p.out_days_90,
        "paceWindow": p.window,
        "seasonal": is_seasonal(name),
        "longOutShown": (status == LONG_OUT and months12 >= LONG_OUT_MIN_MONTHS
                         and (gp_month or 0) >= LONG_OUT_MIN_GP_MONTH and not is_set(name)),
    }


def rank_key(item: Mapping[str, Any]):
    """Profit first, a product without a purchase price after the priced
    ones; revenue next, then the id, so the order never depends on the
    query's."""
    gp = item.get("gpMonth")
    return (gp is None, -(gp or 0.0), -(item.get("revMonth") or 0.0), item["id"])


StopOf = Callable[[int, Optional[str]], Optional[Mapping[str, Any]]]

_KYIV = ZoneInfo("Europe/Kyiv")


def stop_reader(stops: "Stops") -> StopOf:
    """`stop_of` over the standing marks (`core.purchase_stops.standing()`):
    the mark that stops a product — its own, else its brand's — as the page
    reads it: the id that brings it back, the brand when the mark is the
    whole brand's, and the Kyiv day it was made."""
    def stop_of(product_id: int, brand: Optional[str]) -> Optional[Dict[str, Any]]:
        mark = stops.of(product_id, brand)
        if mark is None:
            return None
        return {
            "id": mark.id,
            "brand": mark.brand,
            "since": mark.stopped_at.astimezone(_KYIV).date().isoformat(),
        }
    return stop_of


def restock(rows: Iterable[Mapping[str, Any]], today: date, *,
            lead_time: int = DEFAULT_LEAD_TIME,
            shows_profit: bool,
            stop_of: Optional[StopOf] = None) -> Dict[str, Any]:
    """The answer of `GET /api/stocks/restock`: every listed product, the
    rules it was judged by, and the profit only for whoever may see it.

    `stop_of(product_id, brand)` names the «больше не закупаем» mark that
    covers a product — `{"id", "brand", "since"}`, `brand` set when the mark
    is the whole brand's — or None. A stopped product keeps its status, a
    fact of the shelf, and has nothing to order; the page lists it apart."""
    items: List[Dict[str, Any]] = []
    for row in rows:
        item = assess(row, today, lead_time)
        if item is None:
            continue
        stop = stop_of(item["id"], item["brand"]) if stop_of is not None else None
        item["stop"] = dict(stop) if stop else None
        if stop:
            item["orderQty"] = None
        items.append(item)
    items.sort(key=rank_key)
    if not shows_profit:
        for item in items:
            item["gpMonth"] = None
            item["noCost"] = None
        # Without the profit the order follows the revenue.
        items.sort(key=lambda i: (-(i.get("revMonth") or 0.0), i["id"]))
    return {
        "asOf": today.isoformat(),
        "leadTime": lead_time,
        "showsProfit": shows_profit,
        "rules": {
            "window": RATE_WINDOW_DAYS,
            "longWindow": LONG_WINDOW_DAYS,
            "minRateDays": MIN_RATE_DAYS,
            "safetyDays": SAFETY_DAYS,
            "reviewDays": REVIEW_DAYS,
            "targetCoverDays": TARGET_COVER_DAYS,
            "longOutDays": LONG_OUT_DAYS,
            "longOutMinMonths": LONG_OUT_MIN_MONTHS,
            "longOutMinGpMonth": LONG_OUT_MIN_GP_MONTH,
        },
        "items": items,
    }
