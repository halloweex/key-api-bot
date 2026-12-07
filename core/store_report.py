"""The offline store's week, for the people who run it.

The sales report is the online shop's (`retail`); the store is its own sales
type, `offline` (KeyCRM source 7, the owner's decision of 2026-11-15), and was
in no weekly message at all. This one is about the store alone, and it carries
the numbers the first weeks showed to matter (owner, 2026-11-28), not the
online report's:

- **Items per receipt.** The store sold at the online shop's price per item
  and at half its receipt, because half its receipts held one item against a
  quarter online. The receipt is the lever, so the report states it every
  week, beside the share of one-item receipts and the products most often
  bought alone.
- **A phone number on the receipt.** A receipt without a buyer cannot be
  written to again. The share is a habit at the till, so it is stated weekly.
- **The week by day and by time of day,** because that is how shifts are set.

**Free orders are not receipts.** An order with nothing paid and goods on it
would count as a receipt of ₴0 with several items and move every average
here. It is a certificate redeemed (its money was counted when it was sold:
the owner's decision of 2026-11-14 for retail) or goods given away, and the
data cannot tell the two apart, so they are stated together on a line of
their own and left out of everything else.

**A gift certificate is not a product.** It is money, sold alone by nature:
in the lists of best sellers and of products bought alone it would lead and
say nothing about what the till offered (`is_certificate`). Its receipts
still count everywhere else, because the money arrived on them.

**Margin is at today's purchase price,** the way /margin computes it, and
after the discount on the receipt: each order's costed share of its paid
total. A receipt partly paid by a gift certificate reads as a deep discount,
because the certificate's money arrived when it was sold.

Everything is pure except `build_report`, which reads Postgres through the
weekly report's reader: a failure raises, and the daily tick defers rather
than send a week of zeros (`core/pg_weekly_read.py`).
"""
from __future__ import annotations

import html
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from core.i18n import DEFAULT_LANGUAGE, fmt_int, fmt_window, normalize, t
from core.weekly_report import (
    _delta,
    _money,
    _name,
    _td_right,
    _weekly_run,
    last_complete_week,
    pct_change,
)

# The store's sales type, as Silver materialises it.
STORE_SALES_TYPE = "offline"

TOP_PRODUCTS = 5
TOP_SINGLES = 3

# Time of day as shifts are set: the opening hours, the midday peak that held
# half the receipts in the first fortnight, the afternoon, the evening wave.
# (label, first hour, last hour + 1).
HOUR_BLOCKS: Tuple[Tuple[str, int, int], ...] = (
    ("<12", 0, 12),
    ("12–16", 12, 16),
    ("16–19", 16, 19),
    ("19+", 19, 24),
)

# Who gets this besides the admins: Telegram ids a human typed, empty by
# default — the traffic report's rule and for its reason. The store's
# director is the obvious reader, and adding them is a line in `.env`, not a
# guess from dashboard permissions.
RECIPIENTS_ENV = "KS_STORE_REPORT_RECIPIENTS"


def extra_recipients() -> List[int]:
    """Telegram ids from `KS_STORE_REPORT_RECIPIENTS`, comma-separated.

    A value that is not a number is dropped with a warning: one bad character
    must not cost everybody else the report.
    """
    import logging
    import os

    out: List[int] = []
    for chunk in os.getenv(RECIPIENTS_ENV, "").replace(";", ",").split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        try:
            out.append(int(chunk))
        except ValueError:
            logging.getLogger(__name__).warning(
                "%s: %r is not a Telegram id, skipping", RECIPIENTS_ENV, chunk)
    return out


def audience(admin_ids) -> List[int]:
    """Everyone the store report is written to: the admins, then the list."""
    ids = [int(a) for a in admin_ids] + extra_recipients()
    return list(dict.fromkeys(ids))


# ─── The rows ───────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class StoreOrder:
    """One store order as `ORDERS_SQL` returns it."""
    order_id: int
    day: date
    hour: int
    paid: float
    buyer_id: Optional[int]
    is_new: bool
    units: int
    lines: float        # the goods at the prices on the receipt's lines
    costed: float       # the part of `lines` whose purchase price is known
    cogs: float         # that part's purchase cost, at today's price
    first_day: Optional[date]  # the buyer's first paid day in the store

    @property
    def is_receipt(self) -> bool:
        return self.paid > 0

    @property
    def is_free(self) -> bool:
        """Goods went out and nothing was paid: a certificate redeemed or a
        gift, not a sale."""
        return self.paid <= 0 and self.lines > 0


@dataclass(frozen=True)
class StoreLine:
    """One receipt line as `LINES_SQL` returns it."""
    order_id: int
    name: str
    units: int
    amount: float


@dataclass(frozen=True)
class WeekStats:
    revenue: float = 0.0
    receipts: int = 0
    units: int = 0
    single: int = 0
    with_phone: int = 0
    new_buyers: int = 0
    returning_buyers: int = 0
    lines: float = 0.0
    costed_paid: float = 0.0
    cogs: float = 0.0
    free_orders: int = 0
    free_value: float = 0.0

    @property
    def avg_receipt(self) -> Optional[float]:
        return self.revenue / self.receipts if self.receipts else None

    @property
    def items_per_receipt(self) -> Optional[float]:
        return self.units / self.receipts if self.receipts else None

    @property
    def single_pct(self) -> Optional[float]:
        return self.single / self.receipts * 100 if self.receipts else None

    @property
    def phone_pct(self) -> Optional[float]:
        return self.with_phone / self.receipts * 100 if self.receipts else None

    @property
    def margin_pct(self) -> Optional[float]:
        if self.costed_paid <= 0:
            return None
        return (self.costed_paid - self.cogs) / self.costed_paid * 100

    @property
    def discount_pct(self) -> Optional[float]:
        """What the receipts paid below their lines, as a share of the lines."""
        if self.lines <= 0:
            return None
        return (self.lines - self.revenue) / self.lines * 100


@dataclass(frozen=True)
class DayRow:
    day: date
    revenue: float
    receipts: int


@dataclass(frozen=True)
class BlockRow:
    label: str
    revenue: float
    receipts: int


@dataclass(frozen=True)
class ProductRow:
    name: str
    units: int
    revenue: float


@dataclass(frozen=True)
class StoreReport:
    start: date
    end: date
    current: WeekStats
    previous: WeekStats
    days: List[DayRow] = field(default_factory=list)
    blocks: List[BlockRow] = field(default_factory=list)
    products: List[ProductRow] = field(default_factory=list)
    singles: List[ProductRow] = field(default_factory=list)


# ─── Arithmetic ─────────────────────────────────────────────────────────────


def week_stats(orders: Iterable[StoreOrder]) -> WeekStats:
    """The week's numbers over its receipts; free orders counted apart.

    New and returning are people, not receipts: one buyer twice in a week is
    one new customer. Returning means a first paid day in the store before
    the receipt's own day.
    """
    revenue = lines = costed_paid = cogs = free_value = 0.0
    receipts = units = single = with_phone = free_orders = 0
    new: set = set()
    returning: set = set()
    for o in orders:
        if o.is_free:
            free_orders += 1
            free_value += o.lines
            continue
        if not o.is_receipt:
            continue
        receipts += 1
        revenue += o.paid
        units += o.units
        lines += o.lines
        if o.units == 1:
            single += 1
        if o.buyer_id is not None:
            with_phone += 1
            if o.is_new:
                new.add(o.buyer_id)
            if o.first_day is not None and o.first_day < o.day:
                returning.add(o.buyer_id)
        if o.lines > 0 and o.costed > 0:
            # The receipt's discount spread over its lines, so the margin is
            # on what was paid rather than on the shelf price.
            costed_paid += o.paid * (o.costed / o.lines)
            cogs += o.cogs
    return WeekStats(
        revenue=revenue, receipts=receipts, units=units, single=single,
        with_phone=with_phone, new_buyers=len(new),
        returning_buyers=len(returning), lines=lines,
        costed_paid=costed_paid, cogs=cogs,
        free_orders=free_orders, free_value=free_value,
    )


def by_day(orders: Iterable[StoreOrder], start: date, end: date) -> List[DayRow]:
    """Every day of the week, zeros on a day without a receipt."""
    totals: Dict[date, List[float]] = {}
    for o in orders:
        if o.is_receipt:
            slot = totals.setdefault(o.day, [0.0, 0])
            slot[0] += o.paid
            slot[1] += 1
    days = []
    day = start
    while day <= end:
        revenue, receipts = totals.get(day, [0.0, 0])
        days.append(DayRow(day, float(revenue), int(receipts)))
        day += timedelta(days=1)
    return days


def block_of(hour: int) -> str:
    for label, first, stop in HOUR_BLOCKS:
        if first <= hour < stop:
            return label
    return HOUR_BLOCKS[-1][0]


def by_block(orders: Iterable[StoreOrder]) -> List[BlockRow]:
    totals = {label: [0.0, 0] for label, _f, _s in HOUR_BLOCKS}
    for o in orders:
        if o.is_receipt:
            slot = totals[block_of(o.hour)]
            slot[0] += o.paid
            slot[1] += 1
    return [BlockRow(label, float(v[0]), int(v[1])) for label, v in totals.items()]


# How a gift certificate is named on a receipt line, folded for comparison.
_CERTIFICATE_WORDS = ("certificate", "сертифікат", "сертификат")


def is_certificate(name: str) -> bool:
    """A gift certificate's line, by its name: money, not a product."""
    folded = name.casefold()
    return any(word in folded for word in _CERTIFICATE_WORDS)


def top_products(lines: Iterable[StoreLine], receipt_ids: set,
                 limit: int = TOP_PRODUCTS) -> List[ProductRow]:
    """The week's best sellers by units, on receipts only, certificates
    left out."""
    totals: Dict[str, List[float]] = {}
    for line in lines:
        if line.order_id in receipt_ids and not is_certificate(line.name):
            slot = totals.setdefault(line.name, [0, 0.0])
            slot[0] += line.units
            slot[1] += line.amount
    rows = [ProductRow(name, int(v[0]), float(v[1])) for name, v in totals.items()]
    rows.sort(key=lambda r: (-r.units, -r.revenue, r.name))
    return rows[:limit]


def single_items(lines: Iterable[StoreLine], single_ids: set,
                 limit: int = TOP_SINGLES) -> List[ProductRow]:
    """What was bought on its own most often: the receipts a second step of
    the routine was not offered on. `units` counts receipts; a product alone
    once is not a pattern, and a certificate is not a product."""
    totals: Dict[str, List[float]] = {}
    for line in lines:
        if line.order_id in single_ids and not is_certificate(line.name):
            slot = totals.setdefault(line.name, [0, 0.0])
            slot[0] += 1
            slot[1] += line.amount
    rows = [ProductRow(name, int(v[0]), float(v[1])) for name, v in totals.items()]
    rows.sort(key=lambda r: (-r.units, -r.revenue, r.name))
    return [r for r in rows if r.units >= 2][:limit]


def assemble(orders: Sequence[StoreOrder], lines: Sequence[StoreLine],
             start: date, end: date) -> StoreReport:
    """The report from both weeks' orders and this week's lines."""
    prev_start, prev_end = start - timedelta(days=7), start - timedelta(days=1)
    this_week = [o for o in orders if start <= o.day <= end]
    last_week = [o for o in orders if prev_start <= o.day <= prev_end]
    receipts = {o.order_id for o in this_week if o.is_receipt}
    singles = {o.order_id for o in this_week if o.is_receipt and o.units == 1}
    return StoreReport(
        start=start, end=end,
        current=week_stats(this_week), previous=week_stats(last_week),
        days=by_day(this_week, start, end),
        blocks=by_block(this_week),
        products=top_products(lines, receipts),
        singles=single_items(lines, singles),
    )


# ─── Reads ──────────────────────────────────────────────────────────────────

# Every store order of both weeks with its lines summed: units, the lines'
# value, the part of it with a purchase price and that part's cost. The
# purchase price is today's, one per SKU, as /margin takes it. `first_day`
# is the buyer's first paid day in the store over all time, so a receipt
# whose buyer was there before is a return.
ORDERS_SQL = """
    SELECT s.id, s.order_date,
           EXTRACT(HOUR FROM s.ordered_at AT TIME ZONE 'Europe/Kyiv')::int,
           s.grand_total, s.buyer_id, COALESCE(s.is_new_customer, FALSE),
           COALESCE(x.units, 0), COALESCE(x.lines, 0),
           COALESCE(x.costed, 0), COALESCE(x.cogs, 0), f.first_day
    FROM {silver_orders} s
    LEFT JOIN (
        SELECT l.order_id, SUM(l.quantity) AS units, SUM(l.line_amount) AS lines,
               SUM(l.line_amount) FILTER (WHERE c.pp > 0) AS costed,
               SUM(c.pp * l.quantity) FILTER (WHERE c.pp > 0) AS cogs
        FROM {order_lines} l
        LEFT JOIN (
            SELECT sku, MAX(purchased_price) AS pp FROM {offer_stocks}
            WHERE sku IS NOT NULL GROUP BY sku
        ) c ON c.sku = l.sku
        WHERE l.sales_type = ? AND l.order_date BETWEEN ? AND ?
        GROUP BY l.order_id
    ) x ON x.order_id = s.id
    LEFT JOIN (
        SELECT buyer_id, MIN(order_date) AS first_day FROM {silver_orders}
        WHERE sales_type = ? AND NOT is_return AND is_active_source
          AND grand_total > 0 AND buyer_id IS NOT NULL
        GROUP BY buyer_id
    ) f ON f.buyer_id = s.buyer_id
    WHERE s.sales_type = ? AND NOT s.is_return AND s.is_active_source
      AND s.order_date BETWEEN ? AND ?
"""

# This week's lines, for the best sellers and the one-item receipts.
LINES_SQL = """
    SELECT l.order_id, COALESCE(l.catalog_product_name, l.product_name, ''),
           l.quantity, l.line_amount
    FROM {order_lines} l
    WHERE l.sales_type = ? AND NOT l.is_return AND l.is_active_source
      AND l.order_date BETWEEN ? AND ?
"""


def _order(row) -> StoreOrder:
    (oid, day, hour, paid, buyer, is_new, units, lines, costed, cogs, first) = row
    return StoreOrder(
        order_id=int(oid), day=day, hour=int(hour or 0), paid=float(paid or 0),
        buyer_id=None if buyer is None else int(buyer), is_new=bool(is_new),
        units=int(units or 0), lines=float(lines or 0), costed=float(costed or 0),
        cogs=float(cogs or 0), first_day=first,
    )


def _line(row) -> StoreLine:
    oid, name, units, amount = row
    return StoreLine(int(oid), str(name or ""), int(units or 0), float(amount or 0))


async def build_report(store, today: date,
                       sales_type: str = STORE_SALES_TYPE) -> StoreReport:
    """Read the last complete week and the one before, and assemble them."""
    start, end = last_complete_week(today)
    prev_start = start - timedelta(days=7)
    orders = await _weekly_run(store, ORDERS_SQL, [
        sales_type, prev_start, end, sales_type, sales_type, prev_start, end])
    lines = await _weekly_run(store, LINES_SQL, [sales_type, start, end])
    # `mode="all"` answers a list; the reader's signature also admits the
    # one-row mode's None, which this call never gets.
    return assemble([_order(r) for r in orders or ()],
                    [_line(r) for r in lines or ()], start, end)


# ─── Rendering ──────────────────────────────────────────────────────────────


def _num(value: Optional[float], digits: int, lang: str) -> str:
    if value is None:
        return "—"
    text = f"{value:.{digits}f}"
    return text if normalize(lang) == "en" else text.replace(".", ",")


def _pct(value: Optional[float], lang: str) -> str:
    return "—" if value is None else f"{_num(value, 0, lang)}%"


def _pp(current: Optional[float], previous: Optional[float], lang: str) -> str:
    """A change of a share, in percentage points: '+3 pp'."""
    if current is None or previous is None:
        return t("report.no_base", lang)
    diff = current - previous
    if abs(diff) < 0.5:
        return t("report.flat", lang)
    return f"{'+' if diff > 0 else '−'}{_num(abs(diff), 0, lang)} {t('store.pp', lang)}"


def _maybe_money(value: Optional[float], lang: str) -> str:
    return "—" if value is None else _money(value, lang)


def _change(current: Optional[float], previous: Optional[float], lang: str) -> str:
    if current is None:
        return t("report.no_base", lang)
    return _delta(pct_change(current, previous), lang)


def _rows(report: StoreReport, lang: str) -> List[Tuple[str, str, str, str]]:
    """(label, this week, last week, change) for the numbers table."""
    cur, prev = report.current, report.previous
    return [
        (t("store.row.revenue", lang), _money(cur.revenue, lang),
         _money(prev.revenue, lang), _change(cur.revenue, prev.revenue, lang)),
        (t("store.row.receipts", lang), fmt_int(cur.receipts, lang),
         fmt_int(prev.receipts, lang), _change(cur.receipts, prev.receipts, lang)),
        (t("store.row.avg_receipt", lang), _maybe_money(cur.avg_receipt, lang),
         _maybe_money(prev.avg_receipt, lang),
         _change(cur.avg_receipt, prev.avg_receipt, lang)),
        (t("store.row.items", lang), _num(cur.items_per_receipt, 2, lang),
         _num(prev.items_per_receipt, 2, lang),
         _change(cur.items_per_receipt, prev.items_per_receipt, lang)),
        (t("store.row.single", lang), _pct(cur.single_pct, lang),
         _pct(prev.single_pct, lang), _pp(cur.single_pct, prev.single_pct, lang)),
        (t("store.row.phone", lang), _pct(cur.phone_pct, lang),
         _pct(prev.phone_pct, lang), _pp(cur.phone_pct, prev.phone_pct, lang)),
        (t("store.row.new", lang), fmt_int(cur.new_buyers, lang),
         fmt_int(prev.new_buyers, lang), _change(cur.new_buyers, prev.new_buyers, lang)),
        (t("store.row.returning", lang), fmt_int(cur.returning_buyers, lang),
         fmt_int(prev.returning_buyers, lang),
         _change(cur.returning_buyers, prev.returning_buyers, lang)),
        (t("store.row.margin", lang), _pct(cur.margin_pct, lang),
         _pct(prev.margin_pct, lang), _pp(cur.margin_pct, prev.margin_pct, lang)),
        (t("store.row.discount", lang), _pct(cur.discount_pct, lang),
         _pct(prev.discount_pct, lang), _pp(cur.discount_pct, prev.discount_pct, lang)),
    ]


def _summary(report: StoreReport, lang: str) -> List[str]:
    cur, prev = report.current, report.previous
    lines = [t("store.summary", lang,
               revenue=_money(cur.revenue, lang),
               receipts=fmt_int(cur.receipts, lang),
               delta=_change(cur.revenue, prev.revenue, lang))]
    if cur.receipts:
        lines.append(t("store.summary_basket", lang,
                       receipt=_maybe_money(cur.avg_receipt, lang),
                       items=_num(cur.items_per_receipt, 2, lang),
                       was=_num(prev.items_per_receipt, 2, lang)))
        lines.append(t("store.summary_till", lang,
                       single=_num(cur.single_pct, 0, lang),
                       phone=_num(cur.phone_pct, 0, lang)))
    return lines


def _free_line(report: StoreReport, lang: str) -> Optional[str]:
    cur = report.current
    if not cur.free_orders:
        return None
    return t("store.free", lang, count=fmt_int(cur.free_orders, lang),
             value=_money(cur.free_value, lang))


def _weekday(day: date, lang: str) -> str:
    return f"{t(f'weekday.{day.weekday()}', lang)} {day.strftime('%d.%m')}"


def format_report_rich(report: StoreReport, lang: str = DEFAULT_LANGUAGE) -> str:
    """The store's week as rich HTML, in `lang`."""
    lang = normalize(lang)
    esc = html.escape
    out: List[str] = [
        f"<h1>{esc(t('store.title', lang).upper())}</h1>",
        f"<p>{fmt_window(report.start, report.end, lang)}</p>",
        "<blockquote>" + "<br/>".join(esc(s) for s in _summary(report, lang))
        + "</blockquote>",
        f"<h3>{esc(t('store.numbers', lang).upper())}</h3>",
        "<table bordered striped compact>",
        f"<tr><th></th><th>{esc(t('report.col_this_week', lang))}</th>"
        f"<th>{esc(t('report.col_last_week', lang))}</th>"
        f"<th>{esc(t('report.col_change', lang))}</th></tr>",
    ]
    for label, now, before, change in _rows(report, lang):
        out.append(f"<tr><td>{esc(label)}</td>{_td_right(esc(now))}"
                   f"{_td_right(esc(before))}{_td_right(esc(change))}</tr>")
    out.append("</table>")
    free = _free_line(report, lang)
    if free:
        out.append(f"<p>{esc(free)}</p>")

    out += [
        f"<h3>{esc(t('store.by_day', lang).upper())}</h3>",
        "<table bordered striped compact>",
        f"<tr><th></th><th>{esc(t('report.col_revenue', lang))}</th>"
        f"<th>{esc(t('store.col_receipts', lang))}</th>"
        f"<th>{esc(t('store.col_avg', lang))}</th></tr>",
    ]
    for d in report.days:
        avg = _money(d.revenue / d.receipts, lang) if d.receipts else "—"
        out.append(f"<tr><td>{esc(_weekday(d.day, lang))}</td>"
                   f"{_td_right(_money(d.revenue, lang))}"
                   f"{_td_right(fmt_int(d.receipts, lang))}{_td_right(avg)}</tr>")
    out.append("</table>")

    total = report.current.revenue
    out += [
        f"<h3>{esc(t('store.by_hour', lang).upper())}</h3>",
        "<table bordered striped compact>",
        f"<tr><th></th><th>{esc(t('store.col_receipts', lang))}</th>"
        f"<th>{esc(t('report.col_share', lang))}</th></tr>",
    ]
    for b in report.blocks:
        share = f"{b.revenue / total * 100:.0f}%" if total else "—"
        out.append(f"<tr><td>{esc(b.label)}</td>{_td_right(fmt_int(b.receipts, lang))}"
                   f"{_td_right(share)}</tr>")
    out.append("</table>")

    if report.singles:
        out += [f"<details open><summary>{esc(t('store.singles', lang))}</summary>",
                "<table compact>"]
        for p in report.singles:
            out.append(f"<tr>{_td_right(fmt_int(p.units, lang))}"
                       f"<td>{_name(p.name)}</td></tr>")
        out.append("</table></details>")
    if report.products:
        out += [f"<details><summary>{esc(t('store.top', lang))}</summary>",
                "<table compact>"]
        for p in report.products:
            units = f"{fmt_int(p.units, lang)} {esc(t('store.pcs', lang))}"
            out.append(f"<tr>{_td_right(units)}<td>{_name(p.name)}</td></tr>")
        out.append("</table></details>")
    out.append(f"<p><i>{esc(t('store.margin_note', lang))}</i></p>")
    return "\n".join(out)


def format_report(report: StoreReport, lang: str = DEFAULT_LANGUAGE) -> str:
    """The same week as plain Telegram HTML — the fallback rung."""
    lang = normalize(lang)
    esc = html.escape
    lines: List[str] = [
        f"🏬 <b>{esc(t('store.title', lang))}</b>",
        fmt_window(report.start, report.end, lang),
        "",
    ]
    lines += [esc(s) for s in _summary(report, lang)]
    lines += ["", f"<b>{esc(t('store.numbers', lang))}</b>"]
    for label, now, before, change in _rows(report, lang):
        lines.append(f"• {esc(label)}: {esc(now)} ({esc(before)}) {esc(change)}")
    free = _free_line(report, lang)
    if free:
        lines += ["", esc(free)]
    lines += ["", f"<b>{esc(t('store.by_day', lang))}</b>"]
    for d in report.days:
        lines.append(f"• {esc(_weekday(d.day, lang))}: {_money(d.revenue, lang)}"
                     f" ({fmt_int(d.receipts, lang)})")
    lines += ["", f"<b>{esc(t('store.by_hour', lang))}</b>"]
    for b in report.blocks:
        lines.append(f"• {esc(b.label)}: {fmt_int(b.receipts, lang)}")
    if report.singles:
        lines += ["", f"<b>{esc(t('store.singles', lang))}</b>"]
        for p in report.singles:
            lines.append(f"• {_name(p.name)} ({fmt_int(p.units, lang)})")
    return "\n".join(lines)
