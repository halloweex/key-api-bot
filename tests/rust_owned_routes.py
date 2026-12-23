"""The routes the Rust service answers and the app no longer has.

`rust/contract/access.json` is read out of the app: every route's gates, its
limits, its place in the match order. A route whose Python copy is gone cannot
be read there, so what it holds is declared here in the app's own words: the
same gates, the same limiter, the same query parameters, the same validators
in the same order. Nothing serves this module. What reads it:

* `tests/rust_access_contract.py`, which writes these routes into the contract
  ahead of the app's own;
* `tests/integration/test_rust_pilot_access.py`, which puts them in front of
  the app's routes and asks both services who may ask, how often, and in what
  words a request is refused;
* `tests/unit/test_rust_owned_routes.py`, which holds each declaration to what
  the app answered while the route was its own
  (`tests/helpers/trend_golden.py`), and the app to not having it.

Past its gates and its validators a declared route says `PASSED` and no more:
the answer is the service's. So a validator changed for the app's own routes
changes here as well, and the last of those tests fails: the service has a
copy of each in `rust/crates/ks-api/src/validate.rs`, and the change is not
done until that copy has moved too.
"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator, Optional

from fastapi import Depends, HTTPException, Request
from fastapi.responses import Response
from fastapi.routing import APIRoute

from core.exceptions import ValidationError
from core.filters import parse_period
from core.validators import (
    validate_brand_name, validate_category_id, validate_period, validate_promocode,
    validate_sales_type, validate_source_id,
)
from web.ratelimit import limiter
from web.routes.auth import api_gate, require_permission

PASSED = 299


@limiter.limit("30/minute")
async def get_revenue_trend(
    request: Request,
    period: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    source_id: Optional[int] = None,
    category_id: Optional[int] = None,
    brand: Optional[str] = None,
    promocode: Optional[str] = None,
    sales_type: Optional[str] = "retail",
    # One the service does not know is `previous_period`, never a refusal.
    compare_type: Optional[str] = "previous_period",
    include_forecast: Optional[bool] = False,
    granularity: str = "daily",
    _gate=Depends(require_permission("dashboard")),
):
    """The dashboard's revenue chart: `rust/crates/ks-api/src/trend.rs`."""
    try:
        validate_period(period)
        if granularity not in ("daily", "monthly"):
            raise ValidationError("granularity", "Must be one of: daily, monthly", granularity)
        validate_source_id(source_id)
        validate_category_id(category_id)
        validate_brand_name(brand)
        validate_promocode(promocode)
        validate_sales_type(sales_type)
        parse_period(period, start_date, end_date)
    except ValidationError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return Response(status_code=PASSED)


# In the order the service tries them, which is ahead of the app's.
ROUTES = (
    APIRoute("/api/revenue/trend", get_revenue_trend, methods=["GET"],
             dependencies=[Depends(api_gate)]),
)


@contextmanager
def mounted(app: Any) -> Iterator[None]:
    """`app` with these routes tried before its own, under its middleware."""
    app.router.routes[:0] = ROUTES
    try:
        yield
    finally:
        del app.router.routes[:len(ROUTES)]
