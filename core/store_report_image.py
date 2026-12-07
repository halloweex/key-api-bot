"""The store report's pictures, in the sales report's visual language.

The owner's word on the first store report (2026-12-07): the design was not
the sales report's. So nothing here draws on its own. The card is the sales
report's card — its header, its headline and chip, its cells and marks
(`core/weekly_report_image.py`) — with the store's three cells: receipts,
the average receipt, items per receipt. The days chart and the waterfall are
the sales report's renderers handed the store's week as a `WeeklyReport`
(`core.store_report.weekly_view`), the waterfall saying "receipts" where the
sales report says "orders". The hours chart is the days chart's grouped bars
with the four blocks of the day for labels.

Same contract as the sales report's pictures: Pillow only, and every failure
returns None so the message goes out without the picture.
"""
from __future__ import annotations

import io
import logging
from typing import TYPE_CHECKING, Optional

from core.i18n import DEFAULT_LANGUAGE, fmt_int, fmt_money, normalize, t
from core.weekly_report import pct_change
from core.weekly_report_image import (
    CARD_BG,
    CARD_LINE,
    PAD,
    STATS_TOP,
    H,
    W,
    _draw_header,
    _draw_headline,
    _draw_marks,
    _load_fonts,
    _stat_cell,
    render_days_chart,
    render_grouped_bars,
    render_waterfall,
)

if TYPE_CHECKING:
    from core.store_report import StoreReport

logger = logging.getLogger(__name__)

# The waterfall's two steps in the store's words.
STORE_EFFECT_WORDS = {
    "report.effect_orders_down": "store.effect_receipts_down",
    "report.effect_orders_up": "store.effect_receipts_up",
    "report.effect_check_down": "store.effect_receipt_down",
    "report.effect_check_up": "store.effect_receipt_up",
}


def render_store_card(report: "StoreReport",
                      lang: str = DEFAULT_LANGUAGE) -> Optional[bytes]:
    """The sales report's card with the store's cells, as PNG, or None."""
    from core.store_report import items_text, weekly_view

    try:
        from PIL import Image, ImageDraw

        fonts = _load_fonts()
        if fonts is None:
            return None
        lang = normalize(lang)
        view = weekly_view(report)
        cur, prev = report.current, report.previous
        has_prev = view.previous is not None

        img = Image.new("RGB", (W, H), CARD_BG)
        d = ImageDraw.Draw(img)
        _draw_header(d, view, fonts, lang)
        _draw_headline(d, view, fonts, lang)

        d.line((PAD, STATS_TOP - 40, W - PAD, STATS_TOP - 40), fill=CARD_LINE, width=2)
        width = (W - 2 * PAD) / 3

        def change(now: Optional[float], before: Optional[float]) -> Optional[float]:
            return pct_change(now, before) if has_prev and now is not None else None

        _stat_cell(d, fonts, lang, PAD, t("card.receipts", lang),
                   fmt_int(cur.receipts, lang), [change(cur.receipts, prev.receipts)])
        _stat_cell(d, fonts, lang, PAD + width, t("card.avg_check", lang),
                   fmt_money(cur.avg_receipt or 0, lang),
                   [change(cur.avg_receipt, prev.avg_receipt)])
        _stat_cell(d, fonts, lang, PAD + 2 * width, t("card.items", lang),
                   items_text(cur.items_per_receipt, lang),
                   [change(cur.items_per_receipt, prev.items_per_receipt)])
        _draw_marks(img, fonts)

        buf = io.BytesIO()
        img.save(buf, format="PNG", optimize=True)
        return buf.getvalue()
    except Exception as exc:
        logger.warning("Store report card failed to render: %s", exc, exc_info=True)
        return None


def render_store_days(report: "StoreReport",
                      lang: str = DEFAULT_LANGUAGE) -> Optional[bytes]:
    """The sales report's days chart; receipts under each day."""
    from core.store_report import weekly_view

    try:
        return render_days_chart(weekly_view(report), lang)
    except Exception as exc:
        logger.warning("Store days chart failed to render: %s", exc, exc_info=True)
        return None


def render_store_waterfall(report: "StoreReport",
                           lang: str = DEFAULT_LANGUAGE) -> Optional[bytes]:
    """The sales report's waterfall: receipts, then the average receipt."""
    from core.store_report import weekly_view

    try:
        return render_waterfall(weekly_view(report), lang, words=STORE_EFFECT_WORDS)
    except Exception as exc:
        logger.warning("Store waterfall failed to render: %s", exc, exc_info=True)
        return None


def render_hours_chart(report: "StoreReport",
                       lang: str = DEFAULT_LANGUAGE) -> Optional[bytes]:
    """Revenue by block of the day against last week; receipts under each."""
    from core.store_report import block_label

    if not report.blocks or not any(b.receipts for b in report.blocks):
        return None
    before = {b.label: b.revenue for b in report.previous_blocks}
    return render_grouped_bars(
        [block_label(b.label, lang) for b in report.blocks],
        [b.revenue for b in report.blocks],
        [before.get(b.label, 0.0) for b in report.blocks],
        [b.receipts for b in report.blocks],
        lang, what="Store hours chart", min_slots=7,
    )
