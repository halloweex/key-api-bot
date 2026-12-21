"""
API routes split by domain.

Each sub-module defines its own APIRouter which is composed
into the top-level router exposed by this package.

Authentication is enforced by ``api_gate`` (web/routes/auth.py), applied at
the ``/api`` include in ``web/main.py``. Every endpoint here inherits that
gate automatically; ``PUBLIC_API_PATHS`` over there is the single place to
audit which API paths can be reached without a session.

Admin-only routers add their own ``Depends(require_admin)`` on top of the
gate — both run; require_admin is the stricter check.

A router whose every endpoint belongs to **one tab** carries that tab's
permission here, at the include, rather than repeating it on each endpoint —
the same reason ``api_gate`` lives at the ``/api`` include. Where a module
mixes tabs (``reports`` also serves /marketing, ``analytics`` serves the
dashboard *and* the two charts /marketing shares with it) the gate is on the
endpoint instead, because a router-level one would be a lie about which page
the route belongs to.
"""
from fastapi import APIRouter, Depends

from web.routes.auth import require_admin, require_permission

from .health import router as health_router
from .admin import router as admin_router
from .analytics import router as analytics_router
from .customers import router as customers_router
from .goals import router as goals_router
from .inventory import router as inventory_router
from .assortment import router as assortment_router
from .expenses import router as expenses_router
from .traffic import router as traffic_router
from .users import router as users_router
from .reports import router as reports_router
from .products_intel import router as products_intel_router
from .margin import router as margin_router
from .stock_margin import router as stock_margin_router
from .financial import router as financial_router
from .me import router as me_router
from .webhooks import router as webhooks_router
from .tg_bot import router as tg_bot_router
from .promotions import router as promotions_router
from .ad_spend import router as ad_spend_router

router = APIRouter(tags=["api"])

router.include_router(health_router)
# Operational/internal endpoints (jobs, sync, warehouse, bronze, cache; DuckDB
# maintenance until step 14) require admin role in addition to the api_gate
# session check.
router.include_router(admin_router, dependencies=[Depends(require_admin)])
router.include_router(analytics_router)
router.include_router(customers_router)
router.include_router(goals_router)
router.include_router(
    inventory_router, dependencies=[Depends(require_permission("inventory"))],
)
# Which products are in the profit core and the traffic matrix, by rule
# (core/assortment_matrix.py) — shown on /inventory's «Дозаказ», so its tab.
router.include_router(
    assortment_router, dependencies=[Depends(require_permission("inventory"))],
)
router.include_router(expenses_router)
router.include_router(
    traffic_router, dependencies=[Depends(require_permission("traffic"))],
)
router.include_router(users_router)
router.include_router(reports_router)
router.include_router(
    products_intel_router, dependencies=[Depends(require_permission("products"))],
)
# Cost price and profit. Was `require_admin` on every endpoint here and
# `<AdminGuard>` on the page; it is a permission now so it can be granted to
# one person without making them an admin. Only the admin role holds it by
# default, so no account gained anything the day this changed.
router.include_router(
    margin_router, dependencies=[Depends(require_permission("margin"))],
)
# The margin of every offer in stock, purchase price per offer included. The
# admin role and nobody else (owner's decision, 2026-11-26) — not `margin`,
# which can be ticked for a person who is not an admin (stock_margin.py).
router.include_router(stock_margin_router, dependencies=[Depends(require_admin)])
# The «Финансы» page: revenue against every cost, the business's pay among
# them. The admin role and nobody else, as the stock margin; no tab opens it.
router.include_router(financial_router, dependencies=[Depends(require_admin)])
router.include_router(me_router)
# The customer bot's activity counts, asked of the bot itself (tg_bot.py).
# A tab since the owner opened it to the marketers; admins hold every tab.
router.include_router(
    tg_bot_router, dependencies=[Depends(require_permission("tgbot"))],
)
# The promotions calendar on /marketing (revision 0039). Its two levels
# differ — `view` to read, `edit` to save — so each endpoint carries its own
# `marketing` gate rather than one at the include.
router.include_router(promotions_router)
# The ad spend imported from Meta and the cost of a new customer (revision
# 0043), read on /marketing. One endpoint, one tab, one level.
router.include_router(
    ad_spend_router, dependencies=[Depends(require_permission("marketing"))],
)
# Inbound machine callers: no session, each endpoint authenticates itself.
router.include_router(webhooks_router)
