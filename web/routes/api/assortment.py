"""The assortment matrices, for /inventory's «Дозаказ».

Which products are in the profit core and which in the traffic matrix, by the
rules in `core/assortment_matrix.py`; the page joins the answer to its own
rows by product id. One tab, so the gate is `inventory` at the include in
`web/routes/api/__init__.py`.

`retailGpMonth` is profit, which is the admin role's only, by the same rule
as `gpMonth` on `/api/stocks/restock` (`inventory._is_admin`, one rule for
the section's two answers): anybody else holding the tab gets null in its
place. A read the database refuses is the 503 naming `inventory`
(`assortment_matrix.compute`).
"""
from __future__ import annotations

from fastapi import APIRouter, Request

from core import assortment_matrix
from web.routes.auth import get_current_user
from ._deps import limiter
from .inventory import _is_admin

router = APIRouter()


@router.get("/assortment/matrix")
@limiter.limit("30/minute")
async def get_assortment_matrix(request: Request):
    """Both matrices over the last six full months, member by member. The tab's
    gate is the router's include; the user is read here only to know whether
    to show the profit (the session is resolved once a request)."""
    user = await get_current_user(request) or {}
    matrices = await assortment_matrix.compute()
    return matrices.as_json(include_profit=_is_admin(user))
