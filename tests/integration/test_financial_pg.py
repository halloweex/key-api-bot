"""The «Финансы» page's ten reads, on a Postgres seeded with every case.

`FinancialMixin` (`core/repositories/financial.py`) reads Gold's revenue,
/margin's cost of goods sold, the order expenses, KeyCRM's payment journal,
its warehouse movements, the stock snapshots and the bank statements. Each
read is held here to what it must count and what it must leave out, on
invented rows: a quarter of 2026 seen on 10 March. Bronze's orders are
derived into Silver and Gold the way production derives them
(`tests/integration/pg_tab_seed.py`), the cost of goods is held to /margin's
own answer and the order expenses to /expenses', and the last test runs the
whole answer through the service.

Every table this file writes that `tab_in_postgres` does not clear is
emptied for the test and put back as it was, and so are the four
`meta.mirror_state` rows it sets.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest
import pytest_asyncio

from core import financial as F
from tests.integration.pg_tab_seed import (
    derive, seed, store_that_never_reaches_duckdb, tab_in_postgres,
)

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

UTC = timezone.utc
D = Decimal
TODAY = date(2026, 3, 10)
WINDOW = F.Window.ending(TODAY, 3)                 # January to March 2026
INTERNAL_MANAGER = 30                              # neither wholesale nor a retail manager
B2B_MANAGER = 15                                   # core.duckdb_constants.B2B_MANAGER_ID
STAMP = datetime(2026, 3, 10, 0, 26, tzinfo=UTC)
UNRELATED_STATE = "bronze.financial_test_unrelated"


def utc(day: date, hour: int = 10, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=UTC)


# ─── The orders: Silver and Gold are derived from them ──────────────────────

CATEGORIES = [(1, "Care", None)]
PRODUCTS = [
    (100, "Cream", 1, "BrandA", "SKU-A", 500.0),
    (200, "Serum", 1, "BrandB", "SKU-B", 800.0),
    (300, "Mask", 1, "BrandC", "SKU-C", 100.0),
]
# (id, sku, price, purchased_price): SKU-A on two offers, the dearer cost wins;
# SKU-C has no cost, so its lines are not costed.
STOCKS = [(11, "SKU-A", 500.0, 200.0), (22, "SKU-B", 800.0, 300.0),
          (33, "SKU-C", 100.0, None), (44, "SKU-A", 500.0, 250.0)]
# (id, source_id, status_id, grand_total, ordered_at, buyer_id, manager_id, promocode)
ORDERS = [
    (1, 4, 1, 1300.0, utc(date(2026, 1, 10)), 1, None, None),               # retail
    (2, 4, 1, 200.0, utc(date(2026, 1, 20)), 2, INTERNAL_MANAGER, None),    # internal
    (3, 1, 1, 2400.0, utc(date(2026, 2, 5)), 3, B2B_MANAGER, None),         # wholesale
    (4, 4, 19, 500.0, utc(date(2026, 2, 7)), 4, None, None),                # returned
    (5, 3, 1, 999.0, utc(date(2026, 2, 8)), 5, None, None),                 # a retired source
    (6, 4, 1, 100.0, datetime(2026, 1, 31, 22, 30, tzinfo=UTC), 6, None, None),  # 1 Feb in Kyiv
    (7, 4, 1, 400.0, utc(date(2025, 12, 15)), 7, None, None),               # before the window
    (8, 4, 1, 600.0, utc(date(2026, 3, 5)), 8, None, None),                 # the month going
]
# (id, order_id, product_id, name, quantity, price_sold)
LINES = [
    (1, 1, 100, "Cream", 2, 500.0), (2, 1, 200, "Serum", 1, 300.0),
    (3, 2, 100, "Cream", 1, 200.0),
    (4, 3, 200, "Serum", 3, 800.0),
    (5, 4, 100, "Cream", 1, 500.0),
    (6, 5, 100, "Cream", 1, 999.0),
    (7, 6, 300, "Mask", 1, 100.0),
    (8, 7, 100, "Cream", 1, 400.0),
    (9, 8, 200, "Serum", 1, 600.0),
]
# (id, name, alias, is_active)
EXPENSE_TYPES = [(1, "Courier", "courier", True), (9, "Pay", "pay", True),
                 (12, "Tax", "tax", True), (14, "Goods", "goods", True),
                 (18, "Ads", "ads", False), (25, "Design", "design", True)]
# (id, order_id, expense_type_id, amount, status)
ORDER_EXPENSES = [
    (1, 1, 1, 50.25, "paid"),
    (2, 4, 1, 30.0, "paid"),       # a returned order's cost still counts
    (3, 5, 1, 70.0, "paid"),       # a retired source's does not
    (4, 3, 1, 40.0, "canceled"),   # every status counts, as /expenses counts it
    (5, 7, 1, 20.0, "paid"),       # December: the month before the window
    (6, 6, 1, 10.0, "paid"),       # February in Kyiv
]

# ─── KeyCRM's journal, warehouse and bank ────────────────────────────────────

# (id, kind, is_expense, expense_type_id, amount, status, payment_date, gateway_transaction_id)
JOURNAL = [
    *[(100 + k, "global", True, 9, 1000.0, "paid", utc(date(2025, 7 + k, 15)), None)
      for k in range(6)],                                             # July to December
    (110, "global", True, 9, 400.0, "paid", utc(date(2026, 1, 25)), 2),
    (111, "global", True, 9, 400.0, "paid", utc(date(2026, 1, 25)), 3),
    (112, "global", True, 9, 300.0, "paid", utc(date(2026, 1, 26)), 3),   # one operation, two entries
    (113, "global", True, 18, 250.0, "not_paid", utc(date(2026, 1, 5)), 5),
    (114, "global", True, 18, 999.0, "canceled", utc(date(2026, 1, 5)), 4),  # cancelled: nowhere
    (115, "source", True, 12, 90.0, "paid", utc(date(2026, 1, 7)), None),    # a channel's kind
    (116, "global", False, None, 5000.0, "paid", utc(date(2026, 1, 8)), None),  # an income
    (117, "balance_adjustment", True, 9, 777.0, "paid", utc(date(2026, 1, 9)), None),
    (118, "transfer", True, 9, 888.0, "paid", utc(date(2026, 1, 9)), None),
    (119, "global", True, 25, 60.0, "paid", datetime(2026, 1, 31, 22, 30, tzinfo=UTC), None),
    (120, "global", True, 9, 400.0, "paid", utc(date(2026, 2, 20)), None),
    (121, "global", True, 9, 300.0, "paid", utc(date(2026, 2, 20)), None),
    (122, "global", True, 9, 300.0, "paid", utc(date(2026, 2, 21)), None),
    (130, "global", True, 9, 100.0, "paid", utc(date(2026, 3, 8)), None),
    (131, "global", True, 14, 300.0, "paid", utc(date(2026, 3, 25)), None),  # dated ahead of today
]
# (id, gateway_id, amount, currency, transaction_date)
BANK = [
    (1, 1, 1000.50, "UAH", utc(date(2026, 1, 3))),
    (2, 1, -400.0, "UAH", utc(date(2026, 1, 25))),
    (3, 1, -100.0, "UAH", utc(date(2026, 1, 26))),
    (4, 1, -50.0, "UAH", utc(date(2026, 1, 27))),     # only a cancelled entry points at it
    (5, 10, -12.34, "EUR", utc(date(2026, 1, 5))),
    (6, 10, 5.0, "EUR", utc(date(2026, 1, 6))),
    (7, 1, 300.0, "UAH", datetime(2026, 1, 31, 22, 30, tzinfo=UTC)),   # February in Kyiv
    (8, 1, -999.0, "UAH", utc(date(2025, 12, 20))),   # before the window
    (9, 1, 10.0, "UAH", utc(date(2026, 3, 9))),
    (10, 4, 7.0, "USD", utc(date(2026, 2, 11))),
]
# (id, event, created_at, positions)
MOVEMENTS = [
    (1, "receipt", utc(date(2026, 1, 12)), 3),
    (2, "transfer", utc(date(2026, 1, 13)), 2),
    (3, "edit", utc(date(2026, 1, 14), 9), 1),
    (4, "edit", utc(date(2026, 1, 14), 15), 1),
    (5, "edit", utc(date(2026, 2, 16)), 3),
    (6, "edit", utc(date(2025, 12, 30)), 1),         # inside the pairing margin
    (7, "edit", utc(date(2025, 12, 20)), 1),         # before it
    (8, "stocktaking", utc(date(2026, 3, 9)), 0),    # no positions: still the latest movement
    (9, "receipt", datetime(2026, 1, 31, 22, 30, tzinfo=UTC), 1),     # February in Kyiv
]
# (id, movement_id, offer_id, quantity, price, purchased_price)
MOVEMENT_LINES = [
    (1, 1, 11, 10, 180.0, 200.0),      # at the document's price
    (2, 1, 22, 5, 0.0, 300.0),         # a 0 on the document: the purchase price instead
    (3, 1, 33, 4, None, None),         # neither: nothing
    (4, 2, 11, -3, 500.0, 200.0),
    (5, 2, 11, 3, 500.0, 200.0),
    (6, 3, 11, -2, 0.0, 200.0),        # undone six hours later
    (7, 4, 11, 2, 0.0, 200.0),
    (8, 5, 22, -1, 0.0, None),         # no purchase price: 0
    (9, 5, 22, 0, 0.0, 300.0),         # moved nothing
    (10, 5, 44, 6, 0.0, 250.0),
    (11, 6, 33, 1, 0.0, 10.0),
    (12, 7, 33, -1, 0.0, 10.0),
    (13, 9, 22, 2, 310.0, 300.0),
]
# (date, offer_id, quantity)
SNAPSHOTS = [
    (date(2025, 12, 31), 11, 10),
    (date(2026, 1, 15), 11, 5),        # not the month's last
    (date(2026, 1, 31), 11, 8), (date(2026, 1, 31), 33, 3), (date(2026, 1, 31), 44, 2),
    (date(2026, 3, 9), 22, 1),
]
# table_name → (last_ok_at, failures_since_ok, backfilled_at)
STATES = {
    "bronze.finance_payments": (STAMP, 0, None),
    "bronze.goods_movements": (STAMP, 0, None),
    "bronze.bank_transactions": (STAMP, 3, None),
    "bronze.expenses": (STAMP, 0, STAMP),
    UNRELATED_STATE: (STAMP, 0, None),
}
KEPT = ("bronze.goods_movement_lines", "bronze.goods_movements", "bronze.bank_transactions",
        "bronze.finance_payments", "app.inventory_sku_history")


async def _populate(conn, pool):
    await seed(conn, categories=CATEGORIES, products=PRODUCTS, orders=ORDERS, lines=LINES,
               stocks=STOCKS)
    await derive(pool)
    await conn.executemany(
        "INSERT INTO bronze.expense_types (id, name, alias, is_active) VALUES ($1,$2,$3,$4)",
        EXPENSE_TYPES)
    await conn.executemany(
        "INSERT INTO bronze.expenses (id, order_id, expense_type_id, amount, status)"
        " VALUES ($1,$2,$3,$4,$5)", ORDER_EXPENSES)
    await conn.executemany(
        "INSERT INTO bronze.finance_payments (id, kind, is_expense, expense_type_id, amount,"
        " source_currency, status, payment_date, created_at, gateway_transaction_id, payload)"
        " VALUES ($1,$2,$3,$4,$5,'UAH',$6,$7,$7,$8,'{}')",
        JOURNAL)
    await conn.executemany(
        "INSERT INTO bronze.bank_transactions (id, gateway_id, amount, currency,"
        " transaction_date, created_at) VALUES ($1,$2,$3,$4,$5,$5)", BANK)
    await conn.executemany(
        "INSERT INTO bronze.goods_movements (id, event, created_at, positions, payload)"
        " VALUES ($1,$2,$3,$4,'{}')", MOVEMENTS)
    created = {m[0]: m[2] for m in MOVEMENTS}
    await conn.executemany(
        "INSERT INTO bronze.goods_movement_lines (id, movement_id, offer_id, warehouse_id,"
        " quantity, quantity_before, in_fact, price, purchased_price, created_at, payload)"
        " VALUES ($1,$2,$3,1,$4,0,0,$5,$6,$7,'{}')",
        [(*line, created[line[1]]) for line in MOVEMENT_LINES])
    await conn.executemany(
        "INSERT INTO app.inventory_sku_history (date, offer_id, quantity, reserve, price)"
        " VALUES ($1,$2,$3,0,0)", SNAPSHOTS)
    await conn.executemany(
        "INSERT INTO meta.mirror_state (table_name, last_attempted_at, last_ok_at,"
        " failures_since_ok, backfilled_at) VALUES ($1,$2,$2,$3,$4)",
        [(name, *state) for name, state in STATES.items()])


async def _put_back(conn, kept, states):
    for table in KEPT:
        await conn.execute(f"DELETE FROM {table}")
    for table, rows in kept.items():
        for r in rows:
            columns = list(r.keys())
            await conn.execute(
                f"INSERT INTO {table} ({', '.join(columns)}) VALUES "
                f"({', '.join(f'${i}' for i in range(1, len(columns) + 1))})", *r.values())
    await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = ANY($1)", list(STATES))
    for r in states:
        columns = list(r.keys())
        await conn.execute(
            f"INSERT INTO meta.mirror_state ({', '.join(columns)}) VALUES "
            f"({', '.join(f'${i}' for i in range(1, len(columns) + 1))})", *r.values())


@pytest_asyncio.fixture
async def store(tmp_path, monkeypatch):
    conn = await asyncpg.connect(DSN)
    try:
        kept = {table: await conn.fetch(f"SELECT * FROM {table}") for table in KEPT}
        states = await conn.fetch(
            "SELECT * FROM meta.mirror_state WHERE table_name = ANY($1)", list(STATES))
        for table in KEPT:
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = ANY($1)",
                           list(STATES))
    finally:
        await conn.close()
    store = store_that_never_reaches_duckdb(tmp_path, monkeypatch, "the financial page")
    try:
        async with tab_in_postgres(DSN, monkeypatch, _populate):
            yield store
    finally:
        conn = await asyncpg.connect(DSN)
        try:
            await _put_back(conn, kept, states)
        finally:
            await conn.close()


def _decimals(mapping):
    return {k: (tuple(D(str(x)) for x in v) if isinstance(v, tuple) else D(str(v)))
            for k, v in mapping.items()}


# ─── One read at a time ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_the_imports_rows_and_no_other(store):
    states = await store.get_financial_imports()
    assert set(states) == set(F.STATE_TABLES)
    assert states["bronze.finance_payments"] == F.ImportState(STAMP, 0, None)
    assert states["bronze.bank_transactions"].failures_since_ok == 3
    assert states["bronze.expenses"].backfilled_at == STAMP


@pytest.mark.asyncio
async def test_revenue_is_gold_s_roll_up_over_every_sales_type(store):
    revenue, last = await store.get_financial_revenue(WINDOW.start, WINDOW.end)
    # January: retail 1 300 and internal 200. February: wholesale 2 400 and the
    # order made on 1 February in Kyiv; not the return, not the retired source.
    assert revenue == _decimals({"2026-01": 1500, "2026-02": 2500, "2026-03": 600})
    assert last == date(2026, 3, 5)


@pytest.mark.asyncio
async def test_the_cost_of_goods_is_margin_s(store):
    cogs = await store.get_financial_cogs(WINDOW.start, WINDOW.end)
    # SKU-A at the dearer of its two offers (250), SKU-B at 300, SKU-C uncosted.
    assert cogs == {"2026-01": (D("1050.00"), D("250.00")),
                    "2026-02": (D("900.00"), D("0")),
                    "2026-03": (D("300.00"), D("0"))}
    for sales_type, column in (("all", 0), ("internal", 1)):
        trend = await store.get_margin_trend(WINDOW.start, WINDOW.end, sales_type=sales_type)
        assert {t["month"]: t["cogs"] for t in trend} == {
            m: float(v[column]) for m, v in cogs.items() if sales_type == "all" or v[1]}


@pytest.mark.asyncio
async def test_the_order_expenses_are_expenses_s(store, monkeypatch):
    from core import pg_expenses_read

    expenses = await store.get_financial_order_expenses(WINDOW.before_start, WINDOW.end)
    assert expenses == _decimals({"2025-12": "20.00", "2026-01": "50.25", "2026-02": "80.00"})
    monkeypatch.setattr(pg_expenses_read, "_backfilled", True)
    for month in ("2026-01", "2026-02"):
        summary = await store.get_expense_summary(
            F.first_day(month), F.last_day(month), sales_type="all")
        assert summary["metrics"]["totalExpenses"] == float(expenses[month])


@pytest.mark.asyncio
async def test_the_journal_s_expenses_by_kyiv_month_and_type(store):
    journal, last = await store.get_financial_journal(
        F.kyiv_midnight(WINDOW.journal_start), WINDOW.upper, WINDOW.tomorrow)
    as_cells = {m: {t: (cell.amount, cell.entries) for t, cell in types.items()}
                for m, types in journal.items()}
    assert {m: as_cells[m] for m in ("2025-07", "2025-12")} == {
        "2025-07": {9: (D("1000.00"), 1)}, "2025-12": {9: (D("1000.00"), 1)}}
    # Cancelled, incomes, adjustments and transfers are none of it; a channel's is.
    assert as_cells["2026-01"] == {9: (D("1100.00"), 3), 18: (D("250.00"), 1),
                                   12: (D("90.00"), 1)}
    assert as_cells["2026-02"] == {25: (D("60.00"), 1), 9: (D("1000.00"), 3)}
    # Dated after today, it is March's all the same; but not the journal's last day.
    assert as_cells["2026-03"] == {9: (D("100.00"), 1), 14: (D("300.00"), 1)}
    assert last == date(2026, 3, 8)
    assert min(journal) == "2025-07"


@pytest.mark.asyncio
async def test_the_type_names(store):
    names = await store.get_financial_expense_types()
    assert names == {t[0]: t[1] for t in EXPENSE_TYPES}


@pytest.mark.asyncio
async def test_the_receipts_at_the_document_s_price_and_the_estimate(store):
    receipts, last = await store.get_financial_receipts(
        F.kyiv_midnight(WINDOW.start), WINDOW.upper, WINDOW.tomorrow)
    assert receipts == {
        "2026-01": F.Receipts(D("1800.00"), D("1500.00")),   # not the transfer
        "2026-02": F.Receipts(D("620.00"), D("0")),          # made on 1 February in Kyiv
        "2026-03": F.Receipts(D("0"), D("0")),               # a stocktaking only
    }
    assert last == date(2026, 3, 9)


@pytest.mark.asyncio
async def test_the_edit_lines_from_a_few_days_before(store):
    lines = await store.get_financial_edit_lines(
        F.kyiv_midnight(WINDOW.edits_start), WINDOW.upper)
    assert [(e.line_id, e.offer_id, e.quantity, e.purchased_price, e.month) for e in lines] == [
        (6, 11, -2, D("200.00"), "2026-01"),
        (7, 11, 2, D("200.00"), "2026-01"),
        (8, 22, -1, D("0"), "2026-02"),
        (10, 44, 6, D("250.00"), "2026-02"),
        (11, 33, 1, D("10.00"), "2025-12"),
    ]
    assert lines[0].created_at == utc(date(2026, 1, 14), 9)
    assert F.reversed_edit_lines(lines) == {6, 7}


@pytest.mark.asyncio
async def test_the_stock_at_each_month_s_last_snapshot(store):
    values = await store.get_financial_stock_value(WINDOW.before_start, WINDOW.end)
    # 31 January: 8 at 200, 3 with no cost, 2 at 250. No snapshot in February.
    assert values == _decimals({"2025-12": "2000.00", "2026-01": "2100.00",
                                "2026-03": "300.00"})


@pytest.mark.asyncio
async def test_the_bank_by_month_and_currency(store):
    bank, last = await store.get_financial_bank(
        F.kyiv_midnight(WINDOW.start), WINDOW.upper, WINDOW.tomorrow)
    assert bank == {
        # 400 and 100 are pointed at by live entries (100 by two: counted once);
        # 50 only by a cancelled one.
        "2026-01": {"UAH": F.BankMonth(D("1000.50"), D("550.00"), D("500.00")),
                    "EUR": F.BankMonth(D("5.00"), D("12.34"), D("12.34"))},
        "2026-02": {"UAH": F.BankMonth(D("300.00"), D("0"), D("0")),
                    "USD": F.BankMonth(D("7.00"), D("0"), D("0"))},
        "2026-03": {"UAH": F.BankMonth(D("10.00"), D("0"), D("0"))},
    }
    assert last == date(2026, 3, 9)


# ─── The whole answer ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_the_answer_over_postgres(store, monkeypatch):
    from web.services import financial_service

    async def _store():
        return store

    monkeypatch.setattr(financial_service, "get_store", _store)
    answer = await financial_service.get_overview(3, today=TODAY)
    january, february, march = answer["by_month"]

    assert answer["freshness"] == {"revenue": "2026-03-05", "journal": "2026-03-08",
                                   "stock": "2026-03-09", "bank": "2026-03-09"}
    assert answer["imports"]["bank"] == {"last_ok_at": "2026-03-10T00:26:00Z", "failing": True}

    assert (january["complete"], january["revenue"], january["cogs"]) == (True, 1500, 800)
    assert january["groups"] == {"internal": 250, "delivery": 50, "team": 1100, "ads": 250,
                                 "store": 0, "other": 0, "writeoffs": 0}
    assert january["expenses"] == 1650                          # 1 650.25
    assert (january["remainder"], january["taxes"], january["after_taxes"]) == (-950, 90, -1040)
    assert january["stock"] == {"arrived": 3300, "arrived_estimated_share": 0.4545,
                                "sold": 800, "written_off": 0, "on_hand_end": 2100,
                                "on_hand_change": 100, "paid_to_suppliers": 0}
    assert january["bank"] == {"inflow": 1001, "outflow": 550, "net": 451,
                               "outflow_linked": 500, "outflow_unlinked": 50,
                               "eur_inflow": 5, "eur_outflow": 12}

    # February: the one entry of a team type hides it, and the smallest other with it.
    rows = {r["key"]: r for r in february["types"]}
    assert (rows["t25"]["hidden"], rows["t9"]["hidden"]) == (True, True)
    assert february["groups"]["team"] == 1060 and february["remainder"] == 460
    assert february["stock"]["arrived"] == 2120 and february["stock"]["on_hand_end"] is None
    assert rows["order_delivery"]["prev_amount"] == 50

    assert (march["partial"], march["incomplete_reason"], march["remainder"]) == (
        True, "partial", None)
    assert march["stock"]["paid_to_suppliers"] == 300
    assert {m["type_id"]: m["group"] for m in answer["mapping"]}[14] == "suppliers"
