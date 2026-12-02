"""Ad spend from Meta, and what a new customer cost (revision 0041).

`GET /api/marketing/ad-spend` answers the spend the job `meta_ads_sync`
imports (`core/ad_spend.py`), in UAH and in each account's own currency, by
day or by calendar month, by account and, on request, by campaign. Beside it
are the new retail customers of the same days and the cost of one.
`core/ad_spend_read.py` says which days are answered and how people are
counted.

- **The tab is `marketing`** (`view`), at the include, the router serving
  that tab alone.
- **The period is the dashboard's**: `period`, or `start_date` and
  `end_date`, through `dashboard_service.parse_period` with its validators
  and its range cap. A bad one is a 400 `{"detail": "<field>: ..."}`.
- **Nothing imported is a 503**, "not configured" without a token or an
  account id and "not imported yet" with them, as GA4's funnel answers
  without its key. Stored spend is served whether or not a token is set now,
  and `configured` says which.
- **A read whose Postgres fails is refused**, a 503 naming `ad_spend`, as
  every tab's read is (`core.read_fallback.refuse`).
"""
from __future__ import annotations

import logging
from datetime import date
from typing import Optional

from fastapi import APIRouter, HTTPException, Query, Request

from core import ad_spend_read, meta_ads, read_fallback
from web.services import dashboard_service

from ._deps import ValidationError, limiter, validate_period

router = APIRouter()
logger = logging.getLogger(__name__)

SURFACE = "ad_spend"
GRANULARITIES = ("daily", "monthly")
NOT_CONFIGURED = "Meta ad spend is not configured"
NOT_IMPORTED = "Meta ad spend is not imported yet"


@router.get("/marketing/ad-spend")
@limiter.limit("30/minute")
async def get_ad_spend(
    request: Request,
    period: Optional[str] = Query(None, description="Shortcut: today, yesterday, week, month, all_time, ..."),
    start_date: Optional[str] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="End date (YYYY-MM-DD)"),
    granularity: str = Query("daily", description="daily, or monthly: one point a calendar month"),
    by_campaign: bool = Query(False, description="Each point's campaigns, and the part of the total none of them accounts for"),
):
    """Ad spend by day or month, in UAH and in each account's currency, with
    the new retail customers of the same days and the spend per one of them."""
    try:
        validate_period(period)
        if granularity not in GRANULARITIES:
            raise ValidationError("granularity", "Must be one of: daily, monthly", granularity)
        start, end = dashboard_service.parse_period(period, start_date, end_date)
    except ValidationError as e:
        raise HTTPException(status_code=400, detail=str(e))

    first, last = date.fromisoformat(start), date.fromisoformat(end)
    configured = meta_ads.configured()
    try:
        readings = await ad_spend_read.read(first, last, campaigns=by_campaign,
                                            active_ids=meta_ads.account_ids())
    except Exception as exc:
        raise read_fallback.refuse(SURFACE, exc)
    if not readings.accounts:
        raise HTTPException(status_code=503,
                            detail=NOT_IMPORTED if configured else NOT_CONFIGURED)
    return ad_spend_read.answer(readings, start=first, end=last, granularity=granularity,
                                campaigns=by_campaign, configured=configured)
