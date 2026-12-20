"""The «Финансы» page (`/financial`): admins only.

The month's revenue, cost of goods, expenses by group and what is left, the
warehouse and the connected bank accounts, for the last `months` calendar
months in Kyiv (`web/services/financial_service.py`, `core/financial.py`).
It names the business's pay, so it is gated on the admin **role** at its
include in `web/routes/api/__init__.py`, as `/api/stock-margin` is, and on
no tab: no checkbox can hand it to somebody who is not an admin.

A read the database refuses is a 503 naming `financial`.
"""
import logging

from fastapi import APIRouter, Query, Request

from web.services import financial_service
from ._deps import limiter

router = APIRouter()
logger = logging.getLogger(__name__)


@router.get("/financial/overview")
@limiter.limit("30/minute")
async def get_financial_overview(
    request: Request,
    months: int = Query(13, ge=2, le=25),
):
    """`months` calendar months up to the current one, which is still going."""
    return await financial_service.get_overview(months)
