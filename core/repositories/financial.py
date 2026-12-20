"""The «Финансы» page's reads (`/financial`, admins only).

Ten statements, each through `_financial_run`, which asks Postgres and
nothing else and refuses a failure as a 503 naming `financial`. Every month
is a calendar month in Kyiv: Gold's and Silver's dates already are, and a
`TIMESTAMPTZ` is read between the Kyiv midnights that bound the window
(`core.financial.kyiv_midnight`), then labelled by its Kyiv month. What the
rows make — the groups, the rules, the answer — is `core/financial.py`'s.

The cost of goods sold is /margin's method and its own fragments, not a copy
of them: `_SKU_COST` and `line_window_where`. The statements were measured
on production before the page was drawn; each keeps the meaning it was
measured with.
"""
from __future__ import annotations

import logging
from datetime import date, datetime
from decimal import Decimal
from typing import Dict, Iterable, List, Mapping, Optional, Tuple

from core import read_fallback
from core.duckdb_constants import line_window_where
from core.financial import (
    STATE_TABLES, BankMonth, EditLine, ImportState, Inputs, Receipts, TypeMonth, Window,
    kyiv_midnight,
)
from core.repositories.margin import _SKU_COST

logger = logging.getLogger(__name__)

SURFACE = "financial"
#: The sales type whose cost is an expense of its own, not goods sold.
INTERNAL_SALES_TYPE = "internal"

Journal = Dict[str, Dict[Optional[int], TypeMonth]]


def _latest(days: Iterable[Optional[date]]) -> Optional[date]:
    held = [d for d in days if d is not None]
    return max(held) if held else None


class FinancialMixin:
    """The page's ten reads over Postgres."""

    async def _financial_run(self, sql: str, params: "list | None" = None) -> List[tuple]:
        """Run one statement of the page against Postgres.

        One path, as `_margin_run`'s: the Postgres read, and on any failure a
        refusal — the 503 naming `financial`. Without `KS_PG_DSN` the pool
        raises, and that is the refusal.
        """
        from core.sql_dialect import POSTGRES, render_tables

        from core import pg_financial_read

        params = list(params or [])
        try:
            return await pg_financial_read.fetch(render_tables(sql, POSTGRES), params)
        except Exception as exc:  # noqa: BLE001 — every failure is the refusal
            raise read_fallback.refuse(SURFACE, exc)

    async def get_financial_imports(self) -> Dict[str, ImportState]:
        """The imports' rows in `meta.mirror_state`, by table: whether each
        has ever succeeded, whether it is failing now, and whether the order
        expenses' history is across."""
        rows = await self._financial_run("""
            SELECT table_name, last_ok_at, failures_since_ok, backfilled_at
            FROM meta.mirror_state
            WHERE table_name = ANY(?)
        """, [list(STATE_TABLES)])
        return {r[0]: ImportState(r[1], int(r[2] or 0), r[3]) for r in rows}

    async def get_financial_revenue(
        self, start: date, end: date,
    ) -> Tuple[Dict[str, Decimal], Optional[date]]:
        """Revenue by month: Gold's roll-up rows, every sales type, the month
        of the order's Kyiv date. And the last day Gold holds."""
        rows = await self._financial_run("""
            SELECT to_char(date, 'YYYY-MM') AS month, SUM(revenue) AS revenue, MAX(date) AS last_day
            FROM {gold_daily_revenue}
            WHERE date BETWEEN ? AND ? AND {gold_revenue_rollup}
            GROUP BY 1
        """, [start, end])
        return {r[0]: r[1] for r in rows}, _latest(r[2] for r in rows)

    async def get_financial_cogs(
        self, start: date, end: date,
    ) -> Dict[str, Tuple[Decimal, Decimal]]:
        """The cost of goods sold by month, /margin's way: today's purchase
        price of each SKU (`_SKU_COST`) on the lines every page counts
        (`line_window_where`), the lines with a cost only. Every sales type's,
        and the internal shipments' of it."""
        params: list = [INTERNAL_SALES_TYPE, start, end]
        # The sales type is bound first because it comes first in the text;
        # "all" appends nothing after the dates.
        where = line_window_where("all", params)
        rows = await self._financial_run(f"""
            SELECT
                to_char(l.order_date, 'YYYY-MM') AS month,
                COALESCE(SUM(CASE WHEN os.purchased_price IS NOT NULL AND os.purchased_price > 0
                    THEN os.purchased_price * l.quantity ELSE 0 END), 0) AS cogs_all,
                COALESCE(SUM(CASE WHEN os.purchased_price IS NOT NULL AND os.purchased_price > 0
                    AND l.sales_type = ?
                    THEN os.purchased_price * l.quantity ELSE 0 END), 0) AS cogs_internal
            FROM {{order_lines}} l
            LEFT JOIN {_SKU_COST} os ON l.sku = os.sku
            WHERE {where}
            GROUP BY 1
        """, params)
        return {r[0]: (r[1], r[2]) for r in rows}

    async def get_financial_order_expenses(self, start: date, end: date) -> Dict[str, Decimal]:
        """The order expenses by month, as /expenses counts them: the orders
        that count as revenue (`is_active_source`), returns included, every
        status, by the order's Kyiv date."""
        rows = await self._financial_run("""
            SELECT to_char(s.order_date, 'YYYY-MM') AS month, SUM(e.amount) AS amount
            FROM {expenses} e
            JOIN {silver_orders} s ON e.order_id = s.id
            WHERE s.order_date BETWEEN ? AND ? AND s.is_active_source
            GROUP BY 1
        """, [start, end])
        return {r[0]: r[1] for r in rows}

    async def get_financial_journal(
        self, lower: datetime, upper: datetime, tomorrow: datetime,
    ) -> Tuple[Journal, Optional[date]]:
        """The payment journal's expenses by Kyiv month of `payment_date` and
        type: the sum of `amount` (hryvnias on every entry) and the entries,
        cancelled ones left out, the general and the channels' kinds. And the
        last day of an entry, no later than today."""
        rows = await self._financial_run("""
            SELECT to_char(payment_date AT TIME ZONE 'Europe/Kyiv', 'YYYY-MM') AS month,
                   expense_type_id,
                   SUM(amount) AS amount,
                   COUNT(*) AS entries,
                   MAX((payment_date AT TIME ZONE 'Europe/Kyiv')::date)
                       FILTER (WHERE payment_date < ?) AS last_day
            FROM bronze.finance_payments
            WHERE is_expense
              AND status <> 'canceled'
              AND kind IN ('global', 'source')
              AND payment_date >= ? AND payment_date < ?
            GROUP BY 1, 2
        """, [tomorrow, lower, upper])
        journal: Journal = {}
        for month, type_id, amount, entries, _day in rows:
            journal.setdefault(month, {})[type_id] = TypeMonth(amount, int(entries))
        return journal, _latest(r[4] for r in rows)

    async def get_financial_expense_types(self) -> Dict[int, str]:
        """The type dictionary's names, by id."""
        rows = await self._financial_run("SELECT id, name FROM {expense_types}")
        return {r[0]: r[1] for r in rows}

    async def get_financial_receipts(
        self, lower: datetime, upper: datetime, tomorrow: datetime,
    ) -> Tuple[Dict[str, Receipts], Optional[date]]:
        """The receipts by Kyiv month of the movement: at the document's
        price, and the lines it left at 0 at their own purchase price. And
        the last day of any movement, no later than today."""
        rows = await self._financial_run("""
            SELECT to_char(m.created_at AT TIME ZONE 'Europe/Kyiv', 'YYYY-MM') AS month,
                   COALESCE(SUM(l.quantity * COALESCE(l.price, 0))
                       FILTER (WHERE m.event = 'receipt'), 0) AS doc,
                   COALESCE(SUM(l.quantity * COALESCE(l.purchased_price, 0))
                       FILTER (WHERE m.event = 'receipt' AND COALESCE(l.price, 0) = 0), 0) AS estimated,
                   MAX((m.created_at AT TIME ZONE 'Europe/Kyiv')::date)
                       FILTER (WHERE m.created_at < ?) AS last_day
            FROM bronze.goods_movements m
            LEFT JOIN bronze.goods_movement_lines l ON l.movement_id = m.id
            WHERE m.created_at >= ? AND m.created_at < ?
            GROUP BY 1
        """, [tomorrow, lower, upper])
        return ({r[0]: Receipts(r[1], r[2]) for r in rows}, _latest(r[3] for r in rows))

    async def get_financial_edit_lines(self, lower: datetime, upper: datetime) -> List[EditLine]:
        """Every position of a stock edit that moved something, with its
        offer, its purchase price (0 when it has none) and its movement's
        time and Kyiv month: `core.financial.reversed_edit_lines` pairs them."""
        rows = await self._financial_run("""
            SELECT l.id, l.offer_id, l.quantity, COALESCE(l.purchased_price, 0) AS purchased_price,
                   m.created_at, to_char(m.created_at AT TIME ZONE 'Europe/Kyiv', 'YYYY-MM') AS month
            FROM bronze.goods_movements m
            JOIN bronze.goods_movement_lines l ON l.movement_id = m.id
            WHERE m.event = 'edit' AND l.quantity <> 0
              AND m.created_at >= ? AND m.created_at < ?
            ORDER BY l.id
        """, [lower, upper])
        return [EditLine(r[0], r[1], r[2], r[3], r[4], r[5]) for r in rows]

    async def get_financial_stock_value(self, start: date, end: date) -> Dict[str, Decimal]:
        """The stock at each month's last snapshot, at today's purchase price
        of each offer. A month without a snapshot is not in the answer."""
        rows = await self._financial_run("""
            WITH last_day AS (
                SELECT to_char(date, 'YYYY-MM') AS month, MAX(date) AS day
                FROM {inventory_sku_history}
                WHERE date BETWEEN ? AND ?
                GROUP BY 1
            )
            SELECT ld.month, SUM(h.quantity * COALESCE(os.purchased_price, 0)) AS value
            FROM last_day ld
            JOIN {inventory_sku_history} h ON h.date = ld.day
            LEFT JOIN {offer_stocks} os ON os.id = h.offer_id
            GROUP BY 1
        """, [start, end])
        return {r[0]: r[1] for r in rows}

    async def get_financial_bank(
        self, lower: datetime, upper: datetime, tomorrow: datetime,
    ) -> Tuple[Dict[str, Dict[str, BankMonth]], Optional[date]]:
        """The connected accounts by Kyiv month of the operation and
        currency: in, out, and the part of out a journal entry that is not
        cancelled points at. And the last day of an operation, no later than
        today."""
        rows = await self._financial_run("""
            WITH linked AS (
                SELECT DISTINCT gateway_transaction_id AS id
                FROM bronze.finance_payments
                WHERE gateway_transaction_id IS NOT NULL AND status <> 'canceled'
            )
            SELECT to_char(bt.transaction_date AT TIME ZONE 'Europe/Kyiv', 'YYYY-MM') AS month,
                   bt.currency,
                   COALESCE(SUM(bt.amount) FILTER (WHERE bt.amount > 0), 0) AS inflow,
                   COALESCE(-SUM(bt.amount) FILTER (WHERE bt.amount < 0), 0) AS outflow,
                   COALESCE(-SUM(bt.amount) FILTER (WHERE bt.amount < 0 AND l.id IS NOT NULL), 0)
                       AS outflow_linked,
                   MAX((bt.transaction_date AT TIME ZONE 'Europe/Kyiv')::date)
                       FILTER (WHERE bt.transaction_date < ?) AS last_day
            FROM bronze.bank_transactions bt
            LEFT JOIN linked l ON l.id = bt.id
            WHERE bt.transaction_date >= ? AND bt.transaction_date < ?
            GROUP BY 1, 2
        """, [tomorrow, lower, upper])
        bank: Dict[str, Dict[str, BankMonth]] = {}
        for month, currency, inflow, outflow, linked, _day in rows:
            bank.setdefault(month, {})[currency] = BankMonth(inflow, outflow, linked)
        return bank, _latest(r[5] for r in rows)

    async def get_financial_inputs(self, window: Window) -> Inputs:
        """Everything the page's answer is made of, for one window."""
        upper, tomorrow = window.upper, window.tomorrow
        imports = await self.get_financial_imports()
        revenue, revenue_day = await self.get_financial_revenue(window.start, window.end)
        cogs = await self.get_financial_cogs(window.start, window.end)
        order_expenses = await self.get_financial_order_expenses(window.before_start, window.end)
        journal, journal_day = await self.get_financial_journal(
            kyiv_midnight(window.journal_start), upper, tomorrow)
        type_names = await self.get_financial_expense_types()
        receipts, stock_day = await self.get_financial_receipts(
            kyiv_midnight(window.start), upper, tomorrow)
        edit_lines = await self.get_financial_edit_lines(kyiv_midnight(window.edits_start), upper)
        stock_value = await self.get_financial_stock_value(window.before_start, window.end)
        bank, bank_day = await self.get_financial_bank(kyiv_midnight(window.start), upper, tomorrow)
        freshness: Mapping[str, Optional[date]] = {
            "revenue": revenue_day, "journal": journal_day, "stock": stock_day, "bank": bank_day}
        return Inputs(
            window=window,
            revenue=revenue,
            cogs_all={m: pair[0] for m, pair in cogs.items()},
            cogs_internal={m: pair[1] for m, pair in cogs.items()},
            order_expenses=order_expenses,
            journal=journal,
            type_names=type_names,
            receipts=receipts,
            edit_lines=edit_lines,
            stock_value=stock_value,
            bank=bank,
            freshness=freshness,
            imports=imports,
        )
