"""Chain 6a, the expense-type dictionary, without a database (DN-26).

The Rust worker writes `bronze.expense_types`, the whole dictionary each time.
Here is what Python keeps around that write: the hand-over, the registry's
entry of a chain with no module, that a fault in it stops this chain and not
the full sync it rides in, and the standing watch's verdicts and limits.

What a dictionary lands as is `tests/integration/test_rust_k2_live.py`'s and
the contract's (`rust/contract/expense_types.json`); the watch on real rows is
`tests/integration/test_expense_types_writer.py`'s.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from core import k2_executor, pg_chain_invariants as inv
from core import sync_service as sync_module
from core import write_chains
from core.write_chains import EXPENSE_TYPES as chain

PAYLOAD = [
    {"id": 1, "name": "Доставка", "alias": "delivery", "is_active": True},
    {"id": 2, "name": "dictionaries.expense_types.commission", "alias": "bank_commission"},
    {"id": 3, "name": "dictionaries.expense_types.packing_materials", "alias": None,
     "is_active": False},
]


class TestTheHandOver:
    @pytest.mark.asyncio
    async def test_the_dictionary_is_handed_over_as_keycrm_served_it(self, monkeypatch):
        """The worker resolves the names; Python reads nothing out of them."""
        from core.store import AnalyticsStore

        handed = AsyncMock(return_value={"expense_types": 3})
        monkeypatch.setattr(k2_executor, "hand_over", handed)
        assert await AnalyticsStore().upsert_expense_types(PAYLOAD) == 3
        handed.assert_awaited_once_with("expense-types", PAYLOAD)

    @pytest.mark.asyncio
    async def test_an_empty_payload_is_handed_to_nobody(self, monkeypatch):
        from core.store import AnalyticsStore

        monkeypatch.setattr(k2_executor, "hand_over", AsyncMock(
            side_effect=AssertionError("an empty dictionary handed over")))
        assert await AnalyticsStore().upsert_expense_types([]) == 0


class TestTheRegistrySeesIt:
    def test_the_watermark_is_this_chains_and_moves_with_it(self):
        assert write_chains.chain_for_sync_key("last_sync_expense_types") is chain
        assert "last_sync_expense_types" in write_chains.sync_keys()
        assert "bronze.expense_types" in write_chains.chain_tables()


# ─── full_sync: a fault in this chain stops this chain ─────────────────────


class _Client:
    async def paginate(self, endpoint, params=None, page_size=50):
        if endpoint == "order/expense-type":
            yield PAYLOAD
        return


class _SyncStore:
    """Everything `full_sync` asks of the store, recorded; the dictionary's
    write raises what the test says."""

    def __init__(self, raises: BaseException):
        self.raises = raises
        self.stamped = []

    async def upsert_categories(self, rows):
        return len(rows)

    async def upsert_expense_types(self, rows):
        raise self.raises

    async def upsert_products(self, rows):
        return len(rows)

    async def set_last_sync_time(self, key, timestamp=None):
        self.stamped.append(key)

    async def refresh_sku_inventory_status(self):
        return 0

    async def record_sku_inventory_snapshot(self):
        return False

    async def refresh_warehouse_layers(self, trigger=None):
        return None

    async def get_latest_order_time(self):
        return datetime(2026, 9, 20, tzinfo=timezone.utc)

    async def checkpoint(self):
        return None


async def _full_sync(store):
    service = sync_module.SyncService(store)
    service.sync_managers = AsyncMock(return_value=0)
    service.sync_offers = AsyncMock(return_value=0)
    service.sync_stocks = AsyncMock(return_value=0)
    service._fetch_orders_with_date_filter = AsyncMock(return_value=[])

    async def _client():
        return _Client()

    with patch.object(sync_module, "get_async_client", new=_client):
        return await service.full_sync(days_back=30)


class TestFullSyncContainsThisChainOnly:
    @pytest.mark.asyncio
    async def test_a_failure_leaves_the_watermark_and_the_sync_goes_on(self):
        store = _SyncStore(ConnectionRefusedError("postgres is down"))

        stats = await _full_sync(store)

        assert "ConnectionRefusedError" in stats["expense_types_error"]
        assert "expense_types" not in store.stamped, "the watermark moved over nothing"
        # Products and orders still synced: one dictionary did not cost them.
        assert store.stamped == ["categories", "products", "orders"]


# ─── the standing watch (DN-07) ──────────────────────────────────────────────


class TestTheStandingWatch:
    def test_the_chain_has_a_reader(self):
        assert inv._reader_groups()[chain.CHAIN] == "expense_types"

    def test_an_unresolved_name_is_told_by_the_prefix_the_worker_resolves(self):
        """The watch counts the names still carrying KeyCRM's key. Kills: the
        prefix moved on one side — a dictionary of keys would read as clean."""
        from core.landing_rows import _LOCALISATION_PREFIX

        contract = Path(__file__).resolve().parents[2] / "rust/contract/expense_types.json"
        assert _LOCALISATION_PREFIX == json.loads(
            contract.read_text(encoding="utf-8"))["localisation_prefix"]

    def test_a_full_dictionary_of_display_names_is_clean(self):
        facts = inv.Facts(watched=(chain.CHAIN,),
                          expense_types=inv.ExpenseTypes(rows=27))
        assert inv.check_chain_invariants(facts) == []

    def test_an_empty_dictionary_is_critical(self):
        facts = inv.Facts(watched=(chain.CHAIN,),
                          expense_types=inv.ExpenseTypes(rows=0))
        (issue,) = inv.check_chain_invariants(facts)
        assert (issue.check_name, issue.severity.value) == (inv.DICTIONARY_EMPTY, "CRITICAL")
        assert "Other" in issue.description

    def test_a_localisation_key_standing_as_a_name_is_a_warning_with_ids(self):
        facts = inv.Facts(watched=(chain.CHAIN,), expense_types=inv.ExpenseTypes(
            rows=27, unresolved=2, unresolved_sample=(4, 9)))
        (issue,) = inv.check_chain_invariants(facts)
        assert (issue.check_name, issue.severity.value) == (inv.NAME_UNRESOLVED, "WARN")
        assert issue.sample_ids == (4, 9) and issue.count == 2

    def test_an_unreadable_dictionary_is_unwatched_not_clean(self):
        facts = inv.Facts(watched=(chain.CHAIN,),
                          expense_types=inv.Unwatched("relation does not exist"))
        (issue,) = inv.check_chain_invariants(facts)
        assert issue.check_name == inv.UNWATCHED and chain.CHAIN in issue.description

    def test_both_conditions_are_held_by_a_blind_run(self):
        assert {inv.DICTIONARY_EMPTY, inv.NAME_UNRESOLVED} <= set(inv.CONDITIONS)
        assert all(c.startswith(inv.PREFIX) for c in (inv.DICTIONARY_EMPTY, inv.NAME_UNRESOLVED))


class _Conn:
    def __init__(self):
        self.asked = []

    async def fetch(self, sql, keys):
        self.asked.append(tuple(keys))
        return [{"key": k, "value": "2026-09-13T02:05:00+03:00"} for k in keys]


class TestItsWatermarkIsNotJudgedAtNinetyMinutes:
    """`last_sync_expense_types` moves on the Sunday full sync. At the
    inventory chain's 90 minutes it would page every run of the week."""

    def test_the_chain_opts_out_and_the_others_keep_the_default(self):
        from core import pg_expenses_write, pg_inventory_write

        assert inv.watermark_limit_min(chain) is None
        assert inv.watermark_limit_min(pg_inventory_write) == inv.WATERMARK_MAX_AGE_MIN
        assert inv.watermark_limit_min(pg_expenses_write) == inv.WATERMARK_MAX_AGE_MIN

    @pytest.mark.asyncio
    async def test_its_key_is_not_read_while_chain_1s_still_are(self):
        from core import pg_inventory_write

        conn = _Conn()
        now = datetime(2026, 9, 20, 12, tzinfo=timezone.utc)
        marks = await inv._read_watermarks(
            conn, {chain.CHAIN: None, pg_inventory_write.CHAIN: None}, now)

        assert conn.asked == [tuple(pg_inventory_write.CHAIN_SYNC_KEYS)]
        assert {m.key for m in marks} == set(pg_inventory_write.CHAIN_SYNC_KEYS)
        assert all(m.limit_min == inv.WATERMARK_MAX_AGE_MIN for m in marks)

    @pytest.mark.asyncio
    async def test_alone_it_reads_nothing_at_all(self):
        conn = _Conn()
        now = datetime(2026, 9, 20, 12, tzinfo=timezone.utc)
        assert await inv._read_watermarks(conn, {chain.CHAIN: None}, now) == ()
        assert conn.asked == []

    def test_the_verdict_uses_the_limit_each_mark_carries(self):
        """Carried with the reading, so a chain that declares its own number
        is judged by it and not by chain 1's."""
        mark = inv.WatermarkAge("some_chain", "last_sync_x", "2026-09-20T00:00:00+00:00",
                                age_s=150 * 60, limit_min=180)
        assert inv._watermark_issues((mark,)) == []
        (issue,) = inv._watermark_issues(
            (inv.WatermarkAge("some_chain", "last_sync_x", "x", age_s=150 * 60),))
        assert issue.check_name == inv.WATERMARK_STALE
        assert f"{inv.WATERMARK_MAX_AGE_MIN}-minute" in issue.description


class TestTheFreshnessCheckBridgesTheWeekAfterTheFlip:
    """The key moves on the Sunday full sync, so after a mid-week flip
    `meta.chain_watermarks` had none for up to a week, and it read as "entity
    never synced" on every integrity run until Sunday (review of DN-26);
    DuckDB's frozen stamp stood in, at the same 192 h, until step 14's S14-09
    took the stand-in off: the flip is long past and production holds the
    key. An absent key is "never synced" again, which is then true
    (`tests/unit/test_absent_chain_keys.py`)."""

    NOW = datetime(2026, 9, 24, 9, 0, tzinfo=timezone.utc)   # a Thursday

    def _duckdb(self, expense_types_age_h):
        """DuckDB's `sync_metadata` as Postgres copied it — the rows the check
        reads since step 14's S14-14 (DuckDB's own table until then)."""
        from datetime import timedelta

        # Everything else fresh, so the only thing that can be said is about
        # the dictionary.
        rows = {f"last_sync_{entity}": (self.NOW - timedelta(minutes=5)).isoformat()
                for entity in ("orders", "products", "buyers", "offers", "stocks",
                               "managers", "categories")}
        if expense_types_age_h is not None:
            rows["last_sync_expense_types"] = (
                self.NOW - timedelta(hours=expense_types_age_h)).isoformat()
        return rows

    def _judge(self, rows, marks):
        """Since S14-00 every chain is on Postgres, so every other chain's key
        is judged from `meta.chain_watermarks`: fresh there, as production's
        are, so the only thing that can be said is about the dictionary."""
        from datetime import timedelta

        from core.data_quality import _freshness_check

        fresh = (self.NOW - timedelta(minutes=5)).isoformat()
        others = {key: fresh for key in write_chains.sync_keys()
                  if key != "last_sync_expense_types"}
        return [(i.check_name, i.severity.value, i.count, i.description)
                for i in _freshness_check(self.NOW, frozen_rows=rows,
                                          chain_watermarks={**others, **marks})]

    def test_once_postgres_holds_the_key_it_wins(self):
        """Postgres's stamp is the one judged: a stale Postgres stamp beside a
        fresh DuckDB one is a stall."""
        from datetime import timedelta

        stale = (self.NOW - timedelta(hours=200)).isoformat()
        (issue,) = self._judge(self._duckdb(10), {"last_sync_expense_types": stale})
        assert issue[0] == "freshness_expense_types" and issue[2] == 200
        assert "before the switch" not in issue[3]


# `TestTheCanaryWarnsOnIt` stood here until step 14's S14-11: the canary
# warning `write_chain_precondition_unmet` on the chain's published
# precondition (KS_READ_EXPENSES not postgres), held or latched. The
# precondition, its field on `/api/health` and the canary check went with the
# flags.
