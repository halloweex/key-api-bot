"""The stock by warehouse (`core.warehouse_stocks`): KeyCRM's answer parsed,
the stock step's two writes, revision 0050, and the arithmetic of the page.
Invented figures only. Postgres's half is
`tests/integration/test_warehouse_stocks_pg.py`. Each test names the mutation
it kills."""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from core import warehouse_stocks as ws
from tests import migration_replay as replay

NOW = datetime(2026, 1, 15, 12, tzinfo=timezone.utc)


def _stock(offer, *places, **extra):
    return {"id": offer, "sku": f"S{offer}", "price": 100,
            "quantity": sum(p[1] for p in places), "reserve": sum(p[2] for p in places),
            "warehouse": [{"id": w, "name": f"W{w}", "quantity": q, "reserve": r}
                          for w, q, r in places], **extra}


class TestTheAnswerParsed:
    def test_one_row_per_offer_and_warehouse(self):
        assert ws.rows_of([_stock(1, (1, 5, 2), (2, 3, 0))]) == [
            (1, 1, "W1", 5, 2), (1, 2, "W2", 3, 0)]

    def test_a_malformed_entry_costs_itself_alone(self):
        """Kills: one bad row failing the catalogue's breakdown."""
        bad = _stock(2, (1, 4, 0), (2, 1, 0))
        bad["warehouse"][0]["quantity"] = "4"
        rows = ws.rows_of([_stock(1, (1, 5, 0)), bad, None, {"id": True, "warehouse": []},
                           {"id": 3, "quantity": 7}])
        assert [(r.offer_id, r.warehouse_id) for r in rows] == [(1, 1), (2, 2)]

    @pytest.mark.parametrize("answer", [[], [{"id": 1, "quantity": 4}],
                                        [{"id": 1, "quantity": 0, "warehouse": []}]])
    def test_an_answer_with_no_warehouse_raises(self, answer):
        """Kills: a KeyCRM that drops the breakdown emptying both places."""
        with pytest.raises(ws.BreakdownMissing):
            ws.rows_of(answer)

    def test_the_total_is_handed_over_as_it_always_was(self):
        """Kills: the breakdown reaching chain 1's writer or the Rust worker."""
        stock = _stock(1, (1, 5, 2))
        (plain,) = ws.without_details([stock])
        assert plain == {k: v for k, v in stock.items() if k != "warehouse"}
        assert "warehouse" in stock, "the answer itself is not edited"


class TestTheStockStep:
    @staticmethod
    def _service(monkeypatch, stocks):
        from core import sync_service

        client = SimpleNamespace(fetch_all_stocks=AsyncMock(return_value=stocks))
        store = SimpleNamespace(upsert_stocks=AsyncMock(return_value=9))
        monkeypatch.setattr(sync_service, "get_async_client", AsyncMock(return_value=client))
        return sync_service.SyncService(store=store), client, store  # type: ignore[arg-type]

    @pytest.mark.asyncio
    async def test_one_request_feeds_both(self, monkeypatch):
        stocks = [_stock(1, (1, 5, 2), (2, 3, 0))]
        service, client, store = self._service(monkeypatch, stocks)
        land = AsyncMock()
        monkeypatch.setattr(ws, "land", land)

        assert await service._upsert_stocks_from_keycrm() == 9
        client.fetch_all_stocks.assert_awaited_once_with({"filter[details]": "true"})
        store.upsert_stocks.assert_awaited_once_with(ws.without_details(stocks))
        land.assert_awaited_once_with(stocks)

    @pytest.mark.asyncio
    async def test_a_failed_breakdown_is_stamped_and_holds_nothing(self, monkeypatch):
        """Kills: the breakdown's failure failing the stock step, or passing
        unseen."""
        service, _, _ = self._service(monkeypatch, [_stock(1, (1, 5, 2))])
        stamp = AsyncMock()
        monkeypatch.setattr(ws, "land", AsyncMock(side_effect=OSError("refused")))
        monkeypatch.setattr("core.pg_landing._record_failure", stamp)

        assert await service._upsert_stocks_from_keycrm() == 9
        stamp.assert_awaited_once_with(ws.STOCKS_TABLE, "OSError")


class TestWhatToMove:
    @pytest.mark.parametrize("store,warehouse,offline,expected", [
        (0, 100, 30, 14),      # one a day: fourteen days' worth
        (6, 100, 30, 8),       # six days left: filled up to fourteen
        (7, 100, 30, None),    # exactly seven days is enough
        (0, 5, 30, 5),         # never more than the warehouse has
        (0, 0, 30, None),
        (0, 100, 0, None),     # the store does not sell it
        (0, 100, 1, 1),        # half a unit in fourteen days is one
        (5, 200, 45, 16),
    ])
    def test_the_rule(self, store, warehouse, offline, expected):
        assert ws.to_move(store, warehouse, offline) == expected


def _row(pid, warehouse, store, retail=0, offline=0, name="Plain Cream", price=100, at=NOW):
    return dict(zip(ws.COLUMNS, (pid, name, "", price, warehouse, store, retail, offline, at)))


class TestTheAnswer:
    def test_the_totals_of_each_place(self):
        got = ws.answer([_row(1, 5, 2), _row(2, 0, 3), _row(3, 4, 0), _row(-9, 1, 0)], now=NOW)
        assert got["totals"] == {"all": {"units": 15, "goods": 4},
                                 "warehouse": {"units": 10, "goods": 3},
                                 "store": {"units": 5, "goods": 2}}

    def test_out_online_is_an_empty_warehouse_a_stocked_store_and_online_sales(self):
        got = ws.answer([_row(1, 0, 3, retail=4), _row(2, 0, 3, offline=4), _row(3, 1, 3, retail=4),
                         _row(4, 0, 0, retail=4), _row(5, 0, 1, retail=9)], now=NOW)
        assert [(g["id"], g["sold"]) for g in got["onlineOut"]] == [(5, 9), (1, 4)]

    def test_only_goods_are_listed_and_everything_is_counted(self):
        """Testers, certificates, the ₴1 gifts and an offer without a product."""
        rows = [_row(1, 0, 2, retail=5, name="Тестер Cream"),
                _row(2, 0, 2, retail=5, price=1),
                _row(-3, 0, 2, retail=5)]
        got = ws.answer(rows, now=NOW)
        assert got["onlineOut"] == [] and got["totals"]["store"] == {"units": 6, "goods": 3}

    def test_to_the_store(self):
        got = ws.answer([_row(1, 20, 0, offline=30)], now=NOW)
        assert got["toStore"] == [{"id": 1, "name": "Plain Cream", "brand": None, "warehouse": 20,
                                   "store": 0, "sold": 30, "move": 14}]

    def test_the_age(self):
        assert ws.answer([], now=NOW)["asOf"] is None
        fresh = ws.answer([_row(1, 1, 1, at=NOW - timedelta(hours=2))], now=NOW)
        old = ws.answer([_row(1, 1, 1, at=NOW - timedelta(hours=4))], now=NOW)
        assert (fresh["stale"], old["stale"]) == (False, True)


class TestTheWatch:
    @pytest.mark.parametrize("entry,key", [
        ({"age_seconds": 60, "failures_since_ok": 2, "failing": True}, "mirror_failing"),
        ({"age_seconds": ws.MAX_AGE_S + 60, "failures_since_ok": 0}, "mirror_stale"),
        ({"age_seconds": None, "failures_since_ok": 0}, "mirror_never"),
        ({"age_seconds": 60, "failures_since_ok": 0}, None),
    ])
    def test_the_canary_pages_it_under_a_registered_condition(self, entry, key):
        """Kills: a failing breakdown nobody hears of, or one paged under a
        name the alert journal does not know."""
        from bot.canary import check_mirror_freshness
        from core.alerting import REGISTRY

        fine = {"age_seconds": 60, "failures_since_ok": 0, "failing": False}
        failures, _ = check_mirror_freshness({"mirrors": {
            "bronze.orders": fine,
            ws.STOCKS_TABLE: {"failing": False, "max_age_s": ws.MAX_AGE_S, **entry}}})
        assert [k for k, _ in failures] == ([f"{key}:{ws.STOCKS_TABLE}"] if key else [])
        assert all(k in REGISTRY for k, _ in failures)


class TestTheRevision:
    REV = replay.VERSIONS / "0050_warehouse_stocks.py"

    def test_it_follows_0049_and_is_in_the_lineage_the_code_requires(self):
        """It was the head until 0051, which drops К2's shadow
        (`tests/unit/test_k2_shadow_drop_revision.py`)."""
        from core import pg

        rev = replay.load(self.REV)
        assert (rev.down_revision, rev.revision) == ("0049_k3_shadow", "0050_warehouse_stocks")
        assert rev.revision in [m.revision for m in replay.lineage(pg.REQUIRED_REVISION)]

    def test_it_creates_two_tables_and_the_downgrade_keeps_them(self):
        rev = replay.load(self.REV)
        up = "\n".join(replay.statements(rev, "upgrade"))
        assert tuple(re.findall(r"CREATE TABLE IF NOT EXISTS ([\w.]+)", up)) == rev.TABLES
        assert rev.TABLES == (ws.STOCKS_TABLE, ws.HISTORY_TABLE)
        assert up.count("CREATE") == 2
        assert replay.statements(rev, "downgrade") == []
        assert "BOUND" in (rev.__doc__ or "")
