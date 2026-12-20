"""The «Финансы» page (`/financial`): the window, the reads, the answer.

The window ends with the month still going, in Kyiv; the store reads every
source for it (`FinancialMixin.get_financial_inputs`) and `core.financial`
makes the answer. A read the database refuses is a 503 naming `financial`.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, Optional

from core import financial
from core.store import get_store


async def get_overview(months: int, today: Optional[date] = None) -> Dict[str, Any]:
    """`months` calendar months up to today's, in Kyiv, set side by side."""
    window = financial.Window.ending(today or financial.kyiv_today(), months)
    store = await get_store()
    inputs = await store.get_financial_inputs(window)
    return financial.assemble(inputs)
