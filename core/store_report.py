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

**It looks like the sales report** (owner, 2026-12-07: the first one did
not). The same order — the card, three sentences, the numbers beside last
week's, why revenue moved, the days, the products, how to read it — the same
tags and the same pictures: the card, the days chart and the waterfall are
the sales report's own renderers handed the store's week (`weekly_view`), in
the store's words ("receipts", not "orders"). What is the store's alone is
the basket sentence, the blocks of the day and the two product lists.

Everything is pure except `build_report`, which reads Postgres through the
weekly report's reader: a failure raises, and the daily tick defers rather
than send a week of zeros (`core/pg_weekly_read.py`).
"""
from __future__ import annotations

import html
import statistics
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from core.i18n import DEFAULT_LANGUAGE, fmt_int, fmt_window, normalize, t
from core.weekly_report import (
    ANOMALY_Z,
    BASELINE_WEEKS,
    FIGURE_CARD,
    FIGURE_DAYS,
    FIGURE_WHY,
    MIN_BASELINE_WEEKS,
    DayTotals,
    WeeklyReport,
    WeekTotals,
    _compact,
    _delta,
    _figure,
    _money,
    _name,
    _sales_type_label,
    _signed_money,
    _td_right,
    _weekly_run,
    decompose,
    fetch_weekly_series,
    last_complete_week,
    pct_change,
    share_of,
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
    previous_days: List[DayRow] = field(default_factory=list)
    previous_blocks: List[BlockRow] = field(default_factory=list)
    # Weekly revenue of the complete weeks before this one, the store's own
    # (`fetch_weekly_series`, which drops weeks from before it opened): the
    # sales report's baseline, so the verdict arrives once there are six.
    baseline: List[float] = field(default_factory=list)

    @property
    def has_previous(self) -> bool:
        return bool(self.previous.receipts or self.previous.revenue)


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
             start: date, end: date,
             baseline: Sequence[float] = ()) -> StoreReport:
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
        previous_days=by_day(last_week, prev_start, prev_end),
        previous_blocks=by_block(last_week),
        baseline=list(baseline),
    )


def weekly_view(report: StoreReport) -> WeeklyReport:
    """The store's week in the sales report's shape, receipts for orders.

    What lets the sales report's own pieces — the card's header and chip,
    the days chart, the waterfall, the verdict — draw the store without a
    copy of any of them. No year ago and no product moves: the store has
    neither yet, and the pieces that read them draw nothing without them.
    """
    cur, prev = report.current, report.previous
    has_prev = report.has_previous
    series = report.baseline
    return WeeklyReport(
        start=report.start, end=report.end, sales_type=STORE_SALES_TYPE,
        current=WeekTotals(revenue=cur.revenue, orders=cur.receipts),
        previous=WeekTotals(revenue=prev.revenue, orders=prev.receipts) if has_prev else None,
        year_ago=None,
        baseline_mean=statistics.fmean(series) if series else None,
        # Sample, not population, as the sales report takes it.
        baseline_sd=statistics.stdev(series) if len(series) > 1 else None,
        baseline_weeks=len(series),
        movers=[], product_move_total=0.0,
        days=[DayTotals(d.day, d.revenue, d.receipts) for d in report.days],
        previous_days=([DayTotals(d.day, d.revenue, d.receipts) for d in report.previous_days]
                       if has_prev else []),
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
    baseline = await fetch_weekly_series(store, start, sales_type, BASELINE_WEEKS)
    # `mode="all"` answers a list; the reader's signature also admits the
    # one-row mode's None, which this call never gets.
    return assemble([_order(r) for r in orders or ()],
                    [_line(r) for r in lines or ()], start, end, baseline)


# ─── Rendering ──────────────────────────────────────────────────────────────
#
# The sales report's order and tags (`core/weekly_report.format_report_rich`):
# h1 and the window, the card, a blockquote of three sentences, the numbers
# beside last week's, why revenue moved, the days, then what is the store's
# own, then how to read it and the dashboard button. Headings in upper case
# and no emoji on them: one emoji per screen, and it is the verdict's.

# The hours chart is the store's own; the other three roles are the sales
# report's, so the transport and the tests read one vocabulary.
FIGURE_HOURS = "hours"

_NOTE_Z = "note-z"
_LEVER = "\x00lever\x00"


def _num(value: Optional[float], digits: int, lang: str) -> str:
    if value is None:
        return "—"
    text = f"{value:.{digits}f}"
    return text if normalize(lang) == "en" else text.replace(".", ",")


def items_text(value: Optional[float], lang: str) -> str:
    """Items per receipt as the report and the card write it: '1,70'."""
    return _num(value, 2, lang)


def block_label(label: str, lang: str) -> str:
    """A block of the day in words: 'до 12:00', '12–16', 'після 19:00'."""
    index = [b[0] for b in HOUR_BLOCKS].index(label)
    return t(f"store.block.{index}", lang)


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
        (t("store.row.items", lang), items_text(cur.items_per_receipt, lang),
         items_text(prev.items_per_receipt, lang),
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


def _free_line(report: StoreReport, lang: str) -> Optional[str]:
    cur = report.current
    if not cur.free_orders:
        return None
    return t("store.free", lang, count=fmt_int(cur.free_orders, lang),
             value=_money(cur.free_value, lang))


def _lever_sentence(view: WeeklyReport, lang: str) -> Optional[str]:
    """The sales report's "why" sentence in the store's words: which of the
    two — receipts or the average receipt — carried at least 60% of the
    move, in bold; both when neither did."""
    esc = html.escape
    cur, prev = view.current, view.previous
    if prev is None:
        return None
    delta = cur.revenue - prev.revenue
    receipts_effect, receipt_effect = decompose(cur, prev)
    receipts_share = share_of(receipts_effect, delta)
    receipt_share = share_of(receipt_effect, delta)
    if receipts_share is not None and receipts_share >= 60:
        clause = t("store.lever_receipts_down" if receipts_effect < 0
                   else "store.lever_receipts_up", lang)
        key = "store.why_lever_receipts"
    elif receipt_share is not None and receipt_share >= 60:
        clause = t("store.lever_receipt_down" if receipt_effect < 0
                   else "store.lever_receipt_up", lang)
        key = "store.why_lever_receipt"
    else:
        return esc(t("store.why_both", lang))
    # Escaped whole, then the bold clause dropped in: the sales report's
    # way, so the markup never passes through the escaper.
    return esc(t(key, lang, lever=_LEVER)).replace(_LEVER, f"<b>{esc(clause)}</b>")


def _basket_sentence(report: StoreReport, lang: str) -> Optional[str]:
    """The store's own third sentence: what is in a receipt, and whether the
    till took a phone. The numbers it carries are the store's levers."""
    cur, prev = report.current, report.previous
    if not cur.receipts:
        return None
    if report.has_previous and prev.receipts:
        return t("store.summary_basket", lang,
                 items=items_text(cur.items_per_receipt, lang),
                 was=items_text(prev.items_per_receipt, lang),
                 single=_num(cur.single_pct, 0, lang),
                 phone=_num(cur.phone_pct, 0, lang))
    return t("store.summary_basket_first", lang,
             items=items_text(cur.items_per_receipt, lang),
             single=_num(cur.single_pct, 0, lang),
             phone=_num(cur.phone_pct, 0, lang))


def _rich_summary(report: StoreReport, view: WeeklyReport, lang: str) -> List[str]:
    """Three sentences a reader can stop after: the verdict and the revenue,
    why it moved, and what was in a receipt."""
    esc = html.escape
    cur, prev = view.current, view.previous

    z = view.z
    verdict = ""
    if z is not None:
        if abs(z) < ANOMALY_Z:
            mark, key = "✅", "report.summary_normal"
        elif z > 0:
            mark, key = "🚀", "report.summary_high"
        else:
            mark, key = "⚠️", "report.summary_low"
        verdict = f'{mark} <a href="#{_NOTE_Z}"><b>{esc(t(key, lang))}</b></a> '

    clauses: List[str] = []
    if prev:
        clauses.append(t("report.clause_vs_prev", lang,
                         delta=_delta(pct_change(cur.revenue, prev.revenue), lang)))
    if view.baseline_mean is not None and view.baseline_weeks >= MIN_BASELINE_WEEKS:
        clauses.append(t("report.clause_vs_avg", lang, weeks=view.baseline_weeks,
                         delta=_delta(pct_change(cur.revenue, view.baseline_mean), lang)))
    revenue = (
        esc(t("report.summary_revenue", lang, revenue=_money(cur.revenue, lang),
              clauses=", ".join(clauses)))
        if clauses else f"{esc(t('report.revenue', lang))} {_money(cur.revenue, lang)}."
    )
    parts = [verdict + revenue]
    why = _lever_sentence(view, lang)
    if why:
        parts.append(why)
    basket = _basket_sentence(report, lang)
    if basket:
        parts.append(esc(basket))
    return ["<blockquote>" + "<br/>".join(parts) + "</blockquote>"]


def _rich_numbers(report: StoreReport, lang: str) -> List[str]:
    """Every number beside last week's, then the change — the sales report's
    table, this week in bold. A first week has nothing beside it."""
    esc = html.escape
    has_prev = report.has_previous
    out = [
        "<table bordered compact>",
        f"<tr><th></th><th>{esc(t('report.col_this_week', lang))}</th>"
        f"<th>{esc(t('report.col_last_week', lang))}</th>"
        f"<th>{esc(t('report.col_change', lang))}</th></tr>",
    ]
    for label, now, before, change in _rows(report, lang):
        out.append(
            f"<tr><td>{esc(label)}</td>{_td_right(f'<b>{esc(now)}</b>')}"
            f"{_td_right(esc(before) if has_prev else '')}"
            f"{_td_right(esc(change) if has_prev else '')}</tr>")
    out.append("</table>")
    free = _free_line(report, lang)
    if free:
        out.append(f"<p><i>{esc(free)}</i></p>")
    return out


def _rich_why(view: WeeklyReport, lang: str, figure: Optional[str]) -> List[str]:
    """The move in hryvnia, split into receipts and the average receipt.
    With the waterfall the two-row table is not drawn."""
    cur, prev = view.current, view.previous
    if prev is None:
        return []
    esc = html.escape
    delta = cur.revenue - prev.revenue
    receipts_effect, receipt_effect = decompose(cur, prev)
    out = [f"<h3>{esc(t('report.why_title', lang).upper())}</h3>"]
    if figure:
        out.append(_figure(figure, esc(t("report.fig_why", lang,
                                          delta=_signed_money(delta, lang)))))
        return out

    def row(effect: float, down_key: str, up_key: str) -> str:
        share = share_of(effect, delta)
        return (f"<tr><td>{esc(t(down_key if effect < 0 else up_key, lang))}</td>"
                f"{_td_right(_signed_money(effect, lang))}"
                f"{_td_right(f'{share:.0f}%' if share is not None else '')}</tr>")

    return out + [
        f"<p>{esc(t('report.why_delta', lang, delta=_signed_money(delta, lang)))}</p>",
        "<table compact>",
        row(receipts_effect, "store.effect_receipts_down", "store.effect_receipts_up"),
        row(receipt_effect, "store.effect_receipt_down", "store.effect_receipt_up"),
        "</table>",
    ]


def _rich_days(report: StoreReport, lang: str, figure: Optional[str]) -> List[str]:
    """Seven rows, each against the same weekday the week before, the best
    day in bold; with the chart the table folds under it."""
    if not report.days:
        return []
    esc = html.escape
    prev = {d.day.weekday(): d for d in report.previous_days} if report.has_previous else {}
    best = max(report.days, key=lambda d: d.revenue)
    out = [f"<h3>{esc(t('report.by_day', lang).upper())}</h3>"]
    if figure:
        out.append(_figure(figure, esc(t("store.fig_days", lang))))
        out.append(f"<details><summary>{esc(t('report.table_days', lang))}</summary>")
    out += [
        "<table bordered striped compact>",
        f"<tr><th></th><th>{esc(t('report.col_revenue', lang))}</th>"
        f"<th>{esc(t('store.col_receipts', lang))}</th>"
        f"<th>{esc(t('report.col_week_ago', lang))}</th></tr>",
    ]
    for d in report.days:
        before = prev.get(d.day.weekday())
        label = esc(t(f"weekday.{d.day.weekday()}", lang))
        revenue = _money(d.revenue, lang)
        if d is best and d.revenue:
            label, revenue = f"<b>{label}</b>", f"<b>{revenue}</b>"
        out.append(
            f"<tr><td>{label}</td>{_td_right(revenue)}"
            f"{_td_right(fmt_int(d.receipts, lang))}"
            f"{_td_right(_money(before.revenue, lang) if before else '')}</tr>")
    out.append("</table>")
    if figure:
        out.append("</details>")
    return out


def _rich_hours(report: StoreReport, lang: str, figure: Optional[str]) -> List[str]:
    """The four blocks of the day, as the days are drawn: revenue against
    last week, receipts under each; the table folds under the chart."""
    if not report.blocks or not any(b.receipts for b in report.blocks):
        return []
    esc = html.escape
    total = report.current.revenue
    before = ({b.label: b for b in report.previous_blocks}
              if report.has_previous else {})
    best = max(report.blocks, key=lambda b: b.revenue)
    out = [f"<h3>{esc(t('store.by_hour', lang).upper())}</h3>"]
    if figure:
        out.append(_figure(figure, esc(t("store.fig_hours", lang))))
        out.append(f"<details><summary>{esc(t('store.table_hours', lang))}</summary>")
    out += [
        "<table bordered striped compact>",
        f"<tr><th></th><th>{esc(t('report.col_revenue', lang))}</th>"
        f"<th>{esc(t('store.col_receipts', lang))}</th>"
        f"<th>{esc(t('report.col_share', lang))}</th>"
        f"<th>{esc(t('report.col_week_ago', lang))}</th></tr>",
    ]
    for b in report.blocks:
        label = esc(block_label(b.label, lang))
        revenue = _money(b.revenue, lang)
        if b is best and b.revenue:
            label, revenue = f"<b>{label}</b>", f"<b>{revenue}</b>"
        share = f"{b.revenue / total * 100:.0f}%" if total else ""
        was = before.get(b.label)
        out.append(
            f"<tr><td>{label}</td>{_td_right(revenue)}"
            f"{_td_right(fmt_int(b.receipts, lang))}{_td_right(share)}"
            f"{_td_right(_money(was.revenue, lang) if was else '')}</tr>")
    out.append("</table>")
    if figure:
        out.append("</details>")
    return out


def _rich_products(report: StoreReport, lang: str) -> List[str]:
    """What was bought alone, open — the list a seller acts on — and the
    best sellers folded, as the sales report folds its detail."""
    esc = html.escape
    out: List[str] = []
    if report.singles:
        out += [f"<details open><summary>{esc(t('store.singles', lang))}</summary>",
                "<table compact>"]
        for p in report.singles:
            out.append(f"<tr>{_td_right(fmt_int(p.units, lang))}<td>{_name(p.name)}</td></tr>")
        out += ["</table>",
                f"<p><i>{esc(t('store.singles_note', lang))}</i></p>",
                "</details>"]
    if report.products:
        out += [f"<details><summary>{esc(t('store.top', lang))}</summary>",
                "<table compact>"]
        for p in report.products:
            units = f"{fmt_int(p.units, lang)} {esc(t('store.pcs', lang))}"
            out.append(f"<tr>{_td_right(units)}<td>{_name(p.name)}</td></tr>")
        out += ["</table>", "</details>"]
    return out


def _rich_footnotes(view: WeeklyReport, lang: str) -> List[str]:
    """The verdict's footnote, then the collapsed reading guide: the sales
    report's formula in the store's words, and the store's definitions —
    a free order, the margin, a returning customer."""
    esc = html.escape
    out: List[str] = []
    z = view.z
    if z is not None and view.baseline_sd is not None:
        out.append(
            f'<tg-reference name="{_NOTE_Z}">'
            f"{esc(t('report.note_z', lang, weeks=view.baseline_weeks, z=f'{z:+.1f}', sigma=_compact(view.baseline_sd, lang)))}"
            "</tg-reference>")

    def word(key: str) -> str:
        return r"\text{" + t(key, lang) + "}"

    formula = (f"{word('store.row.revenue')} = {word('store.row.receipts')} "
               rf"\times {word('store.row.avg_receipt')}")
    items = [t("store.howto_split", lang), t("report.howto_days", lang),
             t("store.howto_free", lang), t("store.howto_margin", lang),
             t("store.howto_people", lang)]
    out.append(
        f"<details><summary>{esc(t('report.howto', lang))}</summary>"
        f"<tg-math-block>{esc(formula)}</tg-math-block>"
        "<ul>" + "".join(f"<li>{esc(i)}</li>" for i in items) + "</ul></details>")
    return out


def format_report_rich(
    report: StoreReport,
    dashboard_url: Optional[str] = None,
    lang: str = DEFAULT_LANGUAGE,
    figures: Optional[Mapping[str, str]] = None,
) -> str:
    """The store's week as rich HTML, in `lang`, in the sales report's form.

    `figures` maps a role (`FIGURE_CARD`, `FIGURE_WHY`, `FIGURE_DAYS`,
    `FIGURE_HOURS`) to the media id the transport uploads that picture
    under; a chart that is present folds the table it stands for.
    """
    lang = normalize(lang)
    esc = html.escape
    figs = dict(figures or {})
    view = weekly_view(report)

    out: List[str] = [
        f"<h1>{esc(t('store.title', lang).upper())}</h1>",
        f"<p>{fmt_window(report.start, report.end, lang)} · "
        f"{esc(_sales_type_label(STORE_SALES_TYPE, lang))}</p>",
    ]
    if FIGURE_CARD in figs:
        out.append(_figure(figs[FIGURE_CARD]))
    out += _rich_summary(report, view, lang)
    out += _rich_numbers(report, lang)
    out += _rich_why(view, lang, figs.get(FIGURE_WHY))
    out += _rich_days(report, lang, figs.get(FIGURE_DAYS))
    out += _rich_hours(report, lang, figs.get(FIGURE_HOURS))
    out += _rich_products(report, lang)
    out += _rich_footnotes(view, lang)
    if dashboard_url:
        out.append(
            '<tg-button-row><tg-button type="url" style="primary" '
            f'url="{esc(dashboard_url, quote=True)}">'
            f"{esc(t('report.open_dashboard', lang))}</tg-button></tg-button-row>")
    return "\n".join(out)


def format_report(
    report: StoreReport,
    dashboard_url: Optional[str] = None,
    lang: str = DEFAULT_LANGUAGE,
) -> str:
    """The same week as plain Telegram HTML: the card's caption, then the
    last rung. Short, like the sales report's — a caption has 1 024
    characters, and the detail lives in the rich form."""
    lang = normalize(lang)
    esc = html.escape
    cur, prev = report.current, report.previous
    has_prev = report.has_previous
    view = weekly_view(report)

    def change(now: Optional[float], before: Optional[float]) -> str:
        return _change(now, before, lang) if has_prev else ""

    labels = [t(k, lang) for k in ("store.row.revenue", "store.row.receipts",
                                   "store.row.avg_receipt", "store.row.items")]
    pad = max(len(label) for label in labels)
    lines: List[str] = [
        f"📊 <b>{esc(t('store.title', lang))}</b>",
        f"{fmt_window(report.start, report.end, lang)} · "
        f"{esc(_sales_type_label(STORE_SALES_TYPE, lang))}",
        "",
        f"{labels[0]:<{pad}}   <b>{_money(cur.revenue, lang)}</b>   "
        f"{change(cur.revenue, prev.revenue)}",
        f"{labels[1]:<{pad}}   <b>{fmt_int(cur.receipts, lang)}</b>   "
        f"{change(cur.receipts, prev.receipts)}",
        f"{labels[2]:<{pad}}   <b>{_maybe_money(cur.avg_receipt, lang)}</b>   "
        f"{change(cur.avg_receipt, prev.avg_receipt)}",
        f"{labels[3]:<{pad}}   <b>{items_text(cur.items_per_receipt, lang)}</b>   "
        f"{change(cur.items_per_receipt, prev.items_per_receipt)}",
        "",
    ]
    z = view.z
    if z is not None:
        mark, key = (("✅", "report.normal_range") if abs(z) < ANOMALY_Z
                     else ("🚀", "report.unusually_high") if z > 0
                     else ("⚠️", "report.unusually_low"))
        lines.append(f"{mark} {esc(t(key, lang))}")
    why = _lever_sentence(view, lang)
    if why:
        lines.append(why)
    basket = _basket_sentence(report, lang)
    if basket:
        lines.append(esc(basket))
    free = _free_line(report, lang)
    if free:
        lines += ["", f"<i>{esc(free)}</i>"]
    if dashboard_url:
        lines += ["", f'🔗 <a href="{esc(dashboard_url, quote=True)}">'
                      f"{esc(t('report.open_dashboard', lang))}</a>"]
    return "\n".join(lines)
