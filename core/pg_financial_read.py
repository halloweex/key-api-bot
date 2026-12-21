"""Reading the «Финансы» page (`/financial`) from Postgres.

Ten statements, every one a read, and every table already here: Gold's
revenue, Silver's order lines with the offers' cost (the /margin method),
the order expenses, KeyCRM's payment journal (revision 0047), its warehouse
movements (0048) and its bank statements (0046), the stock snapshots, and
the imports' own rows in `meta.mirror_state`. No migration, no copy, and no
other engine: a failure is refused as a 503 naming `financial`
(`read_fallback.refuse`, in `FinancialMixin._financial_run`).

The statements themselves are `core/repositories/financial.py`'s; what they
make is `core/financial.py`'s.
"""
from __future__ import annotations

import logging
from typing import Any, List, Sequence, Tuple

logger = logging.getLogger(__name__)


async def fetch(sql: str, params: Sequence[Any] = ()) -> List[Tuple]:
    """Run one statement of the page against Postgres and return plain tuples.

    `sql` arrives with `?` markers, the shared bodies' convention, and is
    renumbered for asyncpg here rather than by every caller.
    """
    from core.pg import get_pool, require_revision
    from core.sql_dialect import numbered

    pool = await get_pool()
    await require_revision()
    async with pool.acquire() as conn:
        rows = await conn.fetch(numbered(sql), *params)
    return [tuple(r) for r in rows]
