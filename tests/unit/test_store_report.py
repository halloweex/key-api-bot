"""The weekly store report: the offline store's week, once a week.

What this file guards: a free order is never a receipt (it would move every
average), new and returning are people rather than receipts, the margin is on
what was paid, the report reads the store's sales type and nothing else, and
the job delivers once, to the admins and the list a human typed, under the
store's own row of the sales report's ledger.
"""
from __future__ import annotations

import os
import re
from datetime import date, datetime, timedelta, timezone

import pytest
import pytest_asyncio

from core.store_report import (
    HOUR_BLOCKS,
    RECIPIENTS_ENV,
    STORE_SALES_TYPE,
    StoreLine,
    StoreOrder,
    StoreReport,
    assemble,
    audience,
    block_of,
    build_report,
    by_day,
    extra_recipients,
    format_report,
    format_report_rich,
    single_items,
    top_products,
    week_stats,
)
from tests.helpers.rich_tags import SUPPORTED_TAGS
from tests.helpers.traffic_report_job import TrafficReportJob, _job_store, _seed_gold
from tests.integration.pg_tab_seed import needs_postgres

# 2026-09-08 is a Tuesday: the report's week is 31.08–06.09, the one before
# 24.08–30.08.
TODAY = date(2026, 9, 8)
MON = date(2026, 8, 31)


@pytest.fixture(autouse=True)
def ledger(monkeypatch):
    """The ledgers' Postgres calls over a dict, as in the traffic report's
    tests; the ledger's own proof is `tests/unit/test_report_ledger.py`."""
    from core import pg_traffic_ledger_write, pg_weekly_ledger_write

    rows = {}
    for chain in (pg_weekly_ledger_write, pg_traffic_ledger_write):
        async def mark_sent(week_start, sales_type, revenue, orders, sent_at,
                            chain=chain):
            rows[(chain.CHAIN, week_start, sales_type)] = dict(
                week_start=week_start, sales_type=sales_type, revenue=revenue,
                orders=orders, sent_at=sent_at)

        async def find_sent(week_start, sales_type, chain=chain):
            return rows.get((chain.CHAIN, week_start, sales_type))

        monkeypatch.setattr(chain, "mark_sent", mark_sent)
        monkeypatch.setattr(chain, "find_sent", find_sent)
    return rows


def _order(oid, day, paid, *, units=1, lines=None, costed=None, cogs=0.0,
           buyer=None, new=False, first=None, hour=13):
    lines = paid if lines is None else lines
    return StoreOrder(
        order_id=oid, day=day, hour=hour, paid=paid, buyer_id=buyer, is_new=new,
        units=units, lines=lines, costed=lines if costed is None else costed,
        cogs=cogs, first_day=first,
    )


# ─── Arithmetic ─────────────────────────────────────────────────────────────


class TestTheWeekInNumbers:
    def test_a_free_order_is_not_a_receipt(self):
        """A certificate redeemed or goods given away: goods out, nothing
        paid. As a receipt it would be ₴0 with several items and move every
        average."""
        stats = week_stats([
            _order(1, MON, 1_000, units=1),
            _order(2, MON, 0, units=3, lines=2_400),
        ])
        assert stats.receipts == 1
        assert stats.revenue == 1_000
        assert stats.items_per_receipt == 1
        assert stats.free_orders == 1 and stats.free_value == 2_400

    def test_an_order_with_nothing_on_it_is_neither(self):
        stats = week_stats([_order(1, MON, 0, units=0, lines=0)])
        assert stats.receipts == 0 and stats.free_orders == 0

    def test_items_per_receipt_and_the_one_item_share(self):
        stats = week_stats([
            _order(1, MON, 800, units=1),
            _order(2, MON, 2_000, units=3),
            _order(3, MON, 900, units=1),
            _order(4, MON, 1_500, units=2),
        ])
        assert stats.items_per_receipt == pytest.approx(7 / 4)
        assert stats.single_pct == pytest.approx(50.0)
        assert stats.avg_receipt == pytest.approx(5_200 / 4)

    def test_a_phone_is_a_buyer_on_the_receipt(self):
        stats = week_stats([
            _order(1, MON, 800, buyer=10),
            _order(2, MON, 800, buyer=None),
            _order(3, MON, 800, buyer=11),
            _order(4, MON, 800, buyer=None),
        ])
        assert stats.phone_pct == pytest.approx(50.0)

    def test_new_and_returning_are_people_not_receipts(self):
        """One new customer twice in a week is one new customer; a buyer whose
        first paid day in the store was earlier came back."""
        stats = week_stats([
            _order(1, MON, 800, buyer=10, new=True, first=MON),
            _order(2, MON + timedelta(days=2), 800, buyer=10, first=MON),
            _order(3, MON, 800, buyer=11, first=MON - timedelta(days=10)),
            _order(4, MON + timedelta(days=1), 800, buyer=11,
                   first=MON - timedelta(days=10)),
        ])
        assert stats.new_buyers == 1
        assert stats.returning_buyers == 2, "10 came back on Wednesday, 11 was here before"

    def test_the_margin_is_on_what_was_paid(self):
        """A receipt of ₴2 200 sold for ₴2 000 earns on ₴2 000."""
        stats = week_stats([
            _order(1, MON, 2_000, units=2, lines=2_200, cogs=800),
        ])
        assert stats.margin_pct == pytest.approx((2_000 - 800) / 2_000 * 100)
        assert stats.discount_pct == pytest.approx(200 / 2_200 * 100)

    def test_lines_without_a_purchase_price_are_left_out_of_the_margin(self):
        stats = week_stats([
            _order(1, MON, 1_000, lines=1_000, costed=500, cogs=200),
        ])
        # Paid ₴1 000 for ₴1 000 of lines; the costed half earned on ₴500.
        assert stats.margin_pct == pytest.approx((500 - 200) / 500 * 100)

    def test_an_empty_week_has_no_ratios_rather_than_a_division(self):
        stats = week_stats([])
        assert stats.avg_receipt is None and stats.items_per_receipt is None
        assert stats.single_pct is None and stats.phone_pct is None
        assert stats.margin_pct is None and stats.discount_pct is None

    def test_every_day_of_the_week_is_a_row(self):
        days = by_day([_order(1, MON + timedelta(days=4), 1_000)], MON,
                      MON + timedelta(days=6))
        assert [d.day for d in days] == [MON + timedelta(days=i) for i in range(7)]
        assert [d.receipts for d in days] == [0, 0, 0, 0, 1, 0, 0]

    @pytest.mark.parametrize("hour,label", [
        (9, "<12"), (11, "<12"), (12, "12–16"), (15, "12–16"),
        (16, "16–19"), (18, "16–19"), (19, "19+"), (23, "19+"),
    ])
    def test_the_hour_blocks(self, hour, label):
        assert block_of(hour) == label

    def test_the_blocks_cover_the_day(self):
        hours = set()
        for _label, first, stop in HOUR_BLOCKS:
            hours |= set(range(first, stop))
        assert hours == set(range(24))

    def test_best_sellers_count_receipts_only(self):
        lines = [
            StoreLine(1, "Cleanser", 1, 900), StoreLine(2, "Cream", 2, 2_000),
            StoreLine(3, "Cleanser", 5, 4_500),  # the free order's lines
        ]
        rows = top_products(lines, receipt_ids={1, 2})
        assert [(r.name, r.units) for r in rows] == [("Cream", 2), ("Cleanser", 1)]

    @pytest.mark.parametrize("name", [
        "Gift Certificate 1000", "Подарунковий сертифікат", "Подарочный СЕРТИФИКАТ",
    ])
    def test_a_certificate_is_not_a_product(self, name):
        """Sold alone by nature, it would lead the list of products bought
        alone and say nothing about what the till offered."""
        lines = [StoreLine(1, name, 1, 1_000), StoreLine(2, name, 1, 1_000),
                 StoreLine(3, "Cleanser", 1, 900), StoreLine(4, "Cleanser", 1, 900)]
        assert [r.name for r in single_items(lines, single_ids={1, 2, 3, 4})] == ["Cleanser"]
        assert [r.name for r in top_products(lines, receipt_ids={1, 2, 3, 4})] == ["Cleanser"]

    def test_a_certificate_receipt_is_still_a_receipt(self):
        stats = week_stats([_order(1, MON, 1_000, units=1)])
        assert stats.receipts == 1 and stats.revenue == 1_000

    def test_bought_alone_once_is_not_a_pattern(self):
        lines = [StoreLine(1, "Cleanser", 1, 900), StoreLine(2, "Cleanser", 1, 900),
                 StoreLine(3, "Mask", 1, 150)]
        rows = single_items(lines, single_ids={1, 2, 3})
        assert [(r.name, r.units) for r in rows] == [("Cleanser", 2)]

    def test_assemble_splits_the_two_weeks(self):
        report = assemble([
            _order(1, MON, 1_000), _order(2, MON - timedelta(days=1), 700),
            _order(3, MON - timedelta(days=8), 9_999),  # before both weeks
        ], [], MON, MON + timedelta(days=6))
        assert report.current.revenue == 1_000
        assert report.previous.revenue == 700


# ─── Rendering ──────────────────────────────────────────────────────────────


def _report() -> StoreReport:
    orders = [
        _order(1, MON, 1_200, units=1, buyer=10, new=True, first=MON, hour=10, cogs=500),
        _order(2, MON + timedelta(days=1), 2_000, units=2, lines=2_200, cogs=800,
               buyer=11, hour=14),
        _order(3, MON + timedelta(days=2), 0, units=2, lines=2_400),
        _order(4, MON + timedelta(days=5), 900, units=1, hour=19, cogs=300),
        _order(5, MON + timedelta(days=6), 1_200, units=1, buyer=10, first=MON,
               hour=13, cogs=500),
        _order(6, MON - timedelta(days=6), 1_000, units=1, buyer=12, cogs=300),
    ]
    lines = [
        StoreLine(1, "Cleanser & Co", 1, 1_200), StoreLine(2, "Cleanser & Co", 1, 1_200),
        StoreLine(2, "Cream", 1, 1_000), StoreLine(3, "Cleanser & Co", 2, 2_400),
        StoreLine(4, "Cream", 1, 900), StoreLine(5, "Cleanser & Co", 1, 1_200),
    ]
    return assemble(orders, lines, MON, MON + timedelta(days=6))


class TestTheMessage:
    def test_the_rich_form_uses_only_documented_tags(self):
        tags = set(re.findall(r"<([a-z][a-z0-9-]*)", format_report_rich(_report(), "uk")))
        assert tags <= SUPPORTED_TAGS, tags - SUPPORTED_TAGS

    @pytest.mark.parametrize("lang,title", [
        ("en", "STORE REPORT"), ("uk", "ЗВІТ МАГАЗИНУ"), ("ru", "ОТЧЁТ МАГАЗИНА"),
    ])
    def test_it_renders_in_every_language(self, lang, title):
        rich = format_report_rich(_report(), lang)
        plain = format_report(_report(), lang)
        assert title in rich
        assert "store." not in rich and "store." not in plain, "a key went untranslated"

    def test_a_product_name_is_escaped(self):
        """An ampersand makes Telegram refuse the whole message."""
        rich = format_report_rich(_report(), "en")
        assert "Cleanser &amp; Co" in rich and "Cleanser & Co" not in rich

    def test_free_orders_are_stated_apart(self):
        rich = format_report_rich(_report(), "en")
        assert "(a certificate redeemed or a gift): 1 orders" in rich

    def test_the_week_and_the_numbers_it_states(self):
        report = _report()
        assert report.current.receipts == 4
        assert report.current.revenue == 5_300
        assert report.current.items_per_receipt == pytest.approx(5 / 4)
        plain = format_report(report, "en")
        assert "31.08 – 06.09.2026" in plain
        assert "₴ 5,300 from 4 receipts" in plain

    def test_the_fallback_carries_the_same_summary(self):
        report = _report()
        rich, plain = format_report_rich(report, "uk"), format_report(report, "uk")
        for needle in ("₴ 5\xa0300", "1,25"):  # a thousands gap that does not wrap
            assert needle in rich and needle in plain, needle

    def test_a_first_week_compares_with_nothing_rather_than_crashing(self):
        report = assemble([_order(1, MON, 1_000)], [], MON, MON + timedelta(days=6))
        assert report.previous.receipts == 0
        format_report_rich(report, "en")
        format_report(report, "en")


# ─── Who it goes to ─────────────────────────────────────────────────────────


class TestTheAudience:
    def test_unset_means_the_admins_alone(self, monkeypatch):
        monkeypatch.delenv(RECIPIENTS_ENV, raising=False)
        assert extra_recipients() == []
        assert audience([1, 2]) == [1, 2]

    def test_a_list_is_added_after_the_admins_once(self, monkeypatch):
        monkeypatch.setenv(RECIPIENTS_ENV, "3; 1, 4")
        assert audience([1, 2]) == [1, 2, 3, 4]

    def test_a_malformed_entry_costs_only_itself(self, monkeypatch):
        monkeypatch.setenv(RECIPIENTS_ENV, "3,oops,4")
        assert extra_recipients() == [3, 4]


# ─── The reads ──────────────────────────────────────────────────────────────


class TestTheReads:
    @pytest.mark.asyncio
    async def test_it_asks_for_the_store_and_both_weeks(self, monkeypatch):
        """The parameters line up with the `?` holes: the store's sales type
        everywhere, the two weeks for the orders, this week for the lines."""
        from core import store_report
        from core.sql_dialect import POSTGRES, numbered, render_tables

        calls = []

        async def fake_run(store, sql, params=None, *, mode="all"):
            rendered = numbered(render_tables(sql, POSTGRES))
            assert len(set(re.findall(r"\$\d+", rendered))) == len(params), (rendered, params)
            calls.append(list(params))
            return []

        monkeypatch.setattr(store_report, "_weekly_run", fake_run)
        await build_report(None, TODAY)
        orders, lines = calls
        assert orders == [STORE_SALES_TYPE, MON - timedelta(days=7), MON + timedelta(days=6),
                          STORE_SALES_TYPE, STORE_SALES_TYPE,
                          MON - timedelta(days=7), MON + timedelta(days=6)]
        assert lines == [STORE_SALES_TYPE, MON, MON + timedelta(days=6)]


def _utc(day: date, kyiv_hour: int, minute: int = 0) -> datetime:
    """A Kyiv wall-clock time in late summer (UTC+3) as UTC."""
    return datetime(day.year, day.month, day.day, kyiv_hour - 3, minute, tzinfo=timezone.utc)


STORE = 7  # KeyCRM source 7, the offline store
SHOP = 4

# (id, source, total, ordered_at, buyer) and its lines (product, qty, price).
ORDERS = (
    (701, STORE, 1_200, _utc(MON, 10, 30), 9001, [(1, 1, 1_200)]),
    (702, STORE, 2_000, _utc(MON + timedelta(days=1), 14), 9002, [(1, 1, 1_200), (2, 1, 1_000)]),
    (703, STORE, 0, _utc(MON + timedelta(days=2), 12), 9003, [(1, 2, 1_200)]),
    (704, STORE, 900, _utc(MON + timedelta(days=5), 19, 30), None, [(2, 1, 900)]),
    (705, STORE, 1_200, _utc(MON + timedelta(days=6), 13), 9001, [(1, 1, 1_200)]),
    (711, STORE, 1_000, _utc(MON - timedelta(days=6), 15), 9004, [(2, 1, 1_000)]),
    (801, SHOP, 5_000, _utc(MON + timedelta(days=1), 11), 9005, [(1, 4, 1_250)]),
)


async def _store_weeks(conn, pool):
    from tests.integration.pg_tab_seed import derive, seed

    await seed(
        conn,
        products=[(1, "Product A", None, "BrandX", "SKU-A", 1_200),
                  (2, "Product B", None, "BrandY", "SKU-B", 1_000)],
        stocks=[(1, "SKU-A", 1_200, 500), (2, "SKU-B", 1_000, 300)],
        orders=[(oid, source, 1, total, at, buyer, None, None)
                for oid, source, total, at, buyer, _lines in ORDERS],
        lines=[(oid * 10 + i, oid, pid, f"Product {'AB'[pid - 1]}", qty, price)
               for oid, *_rest, lines in ORDERS
               for i, (pid, qty, price) in enumerate(lines)],
    )
    await derive(pool)


@needs_postgres
class TestTheReadsInPostgres:
    @pytest_asyncio.fixture(autouse=True)
    async def _weeks(self, monkeypatch):
        from tests.integration.pg_tab_seed import tab_in_postgres

        async with tab_in_postgres(os.environ["KS_PG_DSN"], monkeypatch, _store_weeks):
            yield

    @pytest.mark.asyncio
    async def test_the_week_as_silver_derives_it(self):
        report = await build_report(None, TODAY)
        cur = report.current
        assert cur.receipts == 4, "the shop's order and the free one are not receipts"
        assert cur.revenue == pytest.approx(5_300)
        assert cur.units == 5 and cur.single == 3
        assert cur.with_phone == 3
        assert cur.free_orders == 1 and cur.free_value == pytest.approx(2_400)
        assert cur.new_buyers == 2
        assert cur.returning_buyers == 1, "9001 came back on Sunday"
        assert cur.margin_pct == pytest.approx(3_200 / 5_300 * 100)
        assert cur.discount_pct == pytest.approx(200 / 5_500 * 100)
        assert report.previous.receipts == 1 and report.previous.revenue == 1_000

    @pytest.mark.asyncio
    async def test_the_hours_are_kyiv_hours(self):
        report = await build_report(None, TODAY)
        by_label = {b.label: b.receipts for b in report.blocks}
        assert by_label == {"<12": 1, "12–16": 2, "16–19": 0, "19+": 1}

    @pytest.mark.asyncio
    async def test_the_products(self):
        report = await build_report(None, TODAY)
        assert [(p.name, p.units) for p in report.products] == [
            ("Product A", 3), ("Product B", 2)]
        assert [(p.name, p.units) for p in report.singles] == [("Product A", 2)]


# ─── The scheduled job ──────────────────────────────────────────────────────


class StoreReportJob:
    ADMINS = TrafficReportJob.ADMINS
    _capture = staticmethod(TrafficReportJob._capture)

    def _wire(self, monkeypatch, store, tmp_path, report):
        import importlib

        from bot.store_sqlite import SqliteBotStore
        from core import store_report
        from core.scheduler import BackgroundScheduler

        async def _build(_store, _today, sales_type=STORE_SALES_TYPE):
            assert sales_type == STORE_SALES_TYPE
            return report

        monkeypatch.setattr(store_report, "build_report", _build)
        monkeypatch.setattr("bot.store_sqlite.DB_PATH", tmp_path / "prefs.db")
        bot_store = SqliteBotStore()
        bot_store.initialise()
        monkeypatch.setattr("core.bot_store._store", bot_store)
        core_config = importlib.import_module("core.config")
        monkeypatch.setattr(core_config, "ADMIN_USER_IDS", self.ADMINS)

        async def _get_store():
            return store

        monkeypatch.setattr("core.store.get_store", _get_store)
        return BackgroundScheduler()


def _job_report(week_start: date, receipts: bool = True) -> StoreReport:
    orders = [_order(1, week_start, 1_500, units=2, buyer=10)] if receipts else []
    return assemble(orders, [], week_start, week_start + timedelta(days=6))


@needs_postgres
class TestTheScheduledJob(StoreReportJob):
    @pytest_asyncio.fixture(autouse=True)
    async def _warehouse_in_postgres(self, monkeypatch):
        from tests.integration.pg_tab_seed import tab_in_postgres

        async def _nothing(conn, pool):
            pass

        async with tab_in_postgres(os.environ["KS_PG_DSN"], monkeypatch, _nothing):
            yield

    @pytest.mark.asyncio
    async def test_it_delivers_once_and_then_stays_quiet(self, tmp_path, monkeypatch):
        store = await _job_store(tmp_path)
        week_start = await _seed_gold(store)
        scheduler = self._wire(monkeypatch, store, tmp_path, _job_report(week_start))
        sent = self._capture(monkeypatch)

        first = await scheduler._run_store_report()
        assert first["sent"] is True and first["rich"] is True
        assert first["week"] == week_start.isoformat()
        assert len(sent["rich"]) == 1 and sent["text"] == []

        second = await scheduler._run_store_report()
        assert second == {"sent": False, "reason": "already_sent",
                          "week": week_start.isoformat()}
        assert len(sent["rich"]) == 1

    @pytest.mark.asyncio
    async def test_its_week_is_the_stores_row_not_the_shops(
        self, tmp_path, monkeypatch, ledger,
    ):
        """The sales report's ledger, keyed by sales type: delivering the
        store's week must not mark the shop's week as sent."""
        from core import report_ledger

        store = await _job_store(tmp_path)
        week_start = await _seed_gold(store)
        scheduler = self._wire(monkeypatch, store, tmp_path, _job_report(week_start))
        self._capture(monkeypatch)
        await scheduler._run_store_report()

        assert await report_ledger.already_sent(
            report_ledger.WEEKLY, week_start, STORE_SALES_TYPE)
        assert not await report_ledger.already_sent(
            report_ledger.WEEKLY, week_start, "retail")

    @pytest.mark.asyncio
    async def test_it_writes_only_to_admins(self, tmp_path, monkeypatch):
        monkeypatch.delenv(RECIPIENTS_ENV, raising=False)
        store = await _job_store(tmp_path)
        week_start = await _seed_gold(store)
        scheduler = self._wire(monkeypatch, store, tmp_path, _job_report(week_start))
        sent = self._capture(monkeypatch)
        await scheduler._run_store_report()
        written_to = {uid for call in sent["rich"] for uid in call["chat_ids"]}
        assert written_to == set(self.ADMINS)

    @pytest.mark.asyncio
    async def test_a_listed_reader_is_written_to_in_ukrainian(self, tmp_path, monkeypatch):
        monkeypatch.setenv(RECIPIENTS_ENV, "999")
        store = await _job_store(tmp_path)
        week_start = await _seed_gold(store)
        scheduler = self._wire(monkeypatch, store, tmp_path, _job_report(week_start))
        sent = self._capture(monkeypatch)
        result = await scheduler._run_store_report()

        assert result["recipients"] == len(self.ADMINS) + 1
        by_reader = {uid: call["html"] for call in sent["rich"] for uid in call["chat_ids"]}
        assert "ЗВІТ МАГАЗИНУ" in by_reader[999]

    @pytest.mark.asyncio
    async def test_a_week_without_receipts_is_not_sent_or_recorded(
        self, tmp_path, monkeypatch, ledger,
    ):
        store = await _job_store(tmp_path)
        week_start = await _seed_gold(store)
        scheduler = self._wire(monkeypatch, store, tmp_path,
                               _job_report(week_start, receipts=False))
        sent = self._capture(monkeypatch)
        result = await scheduler._run_store_report()
        assert result["sent"] is False and result["reason"] == "no_orders"
        assert sent["rich"] == [] and sent["text"] == [] and not ledger

    @pytest.mark.asyncio
    async def test_it_waits_while_the_warehouse_is_behind(self, tmp_path, monkeypatch):
        store = await _job_store(tmp_path)
        week_start = await _seed_gold(store, complete=False)
        scheduler = self._wire(monkeypatch, store, tmp_path, _job_report(week_start))
        sent = self._capture(monkeypatch)
        result = await scheduler._run_store_report()
        assert result["sent"] is False and result["reason"] == "warehouse_behind"
        assert sent["rich"] == []

    @pytest.mark.asyncio
    async def test_a_rejected_rich_message_falls_back_to_text(self, tmp_path, monkeypatch):
        store = await _job_store(tmp_path)
        week_start = await _seed_gold(store)
        scheduler = self._wire(monkeypatch, store, tmp_path, _job_report(week_start))
        sent = self._capture(monkeypatch, rich=0)
        result = await scheduler._run_store_report()
        assert result["sent"] is True and result["rich"] is False
        assert len(sent["text"]) == 1

    @pytest.mark.asyncio
    async def test_a_send_that_reached_nobody_leaves_the_week_pending(
        self, tmp_path, monkeypatch, ledger,
    ):
        store = await _job_store(tmp_path)
        week_start = await _seed_gold(store)
        scheduler = self._wire(monkeypatch, store, tmp_path, _job_report(week_start))
        self._capture(monkeypatch, rich=0, text=0)
        result = await scheduler._run_store_report()
        assert result["sent"] is False and result["reason"] == "not_delivered"
        assert not ledger
