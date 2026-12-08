"""The assortment matrices for /inventory's «Дозаказ», and the goods no
longer bought.

Which products are in the profit core and which in the traffic matrix, by the
rules in `core/assortment_matrix.py`; the page joins the answer to its own
rows by product id. One tab, so the gate is `inventory` at the include in
`web/routes/api/__init__.py`.

`retailGpMonth` is profit, which is the admin role's only, by the same rule
as `gpMonth` on `/api/stocks/restock` (`inventory._is_admin`, one rule for
the section's two answers): anybody else holding the tab gets null in its
place. A read the database refuses is the 503 naming `inventory`.

The goods no longer bought (`core/purchase_stops.py`, revision 0045) are the
same tab's: `view` lists them, and `edit` marks a good or brings it back, so
the two writes carry `require_permission("inventory", "edit")` on top of the
include's gate. An invalid field is a 400 `{"detail": "<field>: <reason>"}`,
as /marketing's promotions answer, and so is an id past its column. Who
marked a good is never served, only whether it was the caller. Writes are
limited as reads are, 30 a minute.
"""
from __future__ import annotations

import json
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Request

from core import assortment_matrix, purchase_stops, read_fallback
from core.exceptions import ValidationError
from web.routes.auth import get_current_user, require_permission
from ._deps import limiter, validate_db_int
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


def _user_id(user: Dict[str, Any]) -> Optional[int]:
    value = user.get("user_id")
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _refused(exc: ValidationError) -> HTTPException:
    return HTTPException(status_code=400, detail=f"{exc.field}: {exc.message}")


def _stop_id(stop_id: int) -> int:
    try:
        validate_db_int(stop_id, "stop_id", bits=64)
    except ValidationError as exc:
        raise _refused(exc) from None
    return stop_id


async def _body(request: Request) -> purchase_stops.StopIn:
    """The request's JSON, parsed and checked, or the 400 naming the field."""
    raw = await request.body()
    try:
        payload: Any = json.loads(raw) if raw else None
    except (ValueError, UnicodeDecodeError, RecursionError):
        raise HTTPException(status_code=400, detail="body: Must be a JSON object") from None
    try:
        return purchase_stops.parse(payload)
    except ValidationError as exc:
        raise _refused(exc) from None


@router.get("/assortment/stops")
@limiter.limit("30/minute")
async def get_purchase_stops(request: Request):
    """Every standing mark, oldest first."""
    user = await get_current_user(request) or {}
    try:
        stops = await purchase_stops.standing()
    except Exception as exc:  # noqa: BLE001 — every failure is the refusal
        raise read_fallback.refuse("inventory", exc)
    viewer = _user_id(user)
    return {"stops": [mark.to_json(viewer) for mark in stops.marks]}


@router.post("/assortment/stops")
@limiter.limit("30/minute")
async def stop_purchase(
    request: Request,
    user=Depends(require_permission("inventory", "edit")),
):
    """Mark a product, or a whole brand, as no longer bought. A good marked
    already answers the mark that stands, with `created: false`."""
    data = await _body(request)
    viewer = _user_id(user)
    mark, created = await purchase_stops.stop(data, by=viewer)
    return {"stop": mark.to_json(viewer), "created": created}


@router.delete("/assortment/stops/{stop_id}")
@limiter.limit("30/minute")
async def restore_purchase(
    request: Request,
    stop_id: int,
    user=Depends(require_permission("inventory", "edit")),
):
    """Bring a good back: its mark stops standing. 404 when no standing mark
    has this id."""
    _stop_id(stop_id)
    try:
        await purchase_stops.restore(stop_id, by=_user_id(user))
    except purchase_stops.StopNotFound:
        raise HTTPException(status_code=404, detail="No standing mark has this id") from None
    return {"restored": True, "id": stop_id}
