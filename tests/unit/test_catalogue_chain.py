"""Chain 6, the catalogue (products and categories), without a database.

The Rust worker writes both tables, the whole catalogue each time. Here is
what Python keeps around that write: the registry's entry of a chain with no
module, the record of the chain's write instants as the standing watch reads
it (`core.catalogue_record`), the two full-catalogue sites that alone may hand
a catalogue over, that a fault in it costs the catalogue and not the tick or
the full sync it rides in, the watch's verdicts, and the step on /api/health.

What a catalogue lands as is `tests/integration/test_rust_k2_live.py`'s and
the contracts' (`rust/contract/{products,categories}.json`); the watch on real
rows is `tests/integration/test_catalogue_writer.py`'s.
"""
from __future__ import annotations

import ast
import json
import pathlib
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import analytics_captures, catalogue_record, chain_latch, k2_executor
from core import pg_chain_invariants as inv
from core import write_chains
from core.write_chains import CATALOGUE as chain

ROOT = pathlib.Path(__file__).resolve().parents[2]
UTC = timezone.utc

PRODUCTS = [
    {"id": 1, "name": "Toner", "category_id": 10, "sku": "T-1", "min_price": 250,
     "custom_fields": [{"uuid": "CT_1001", "value": ["COSRX"]}]},
    {"id": 2, "name": "Serum", "category_id": 11, "sku": "S-2", "price": 410.5},
]
CATEGORIES = [{"id": 10, "name": "Care", "parent_id": None},
              {"id": 11, "name": "Serums", "parent_id": 10}]


# ─── the hand-over (T-1) ─────────────────────────────────────────────────────


class TestTheHandOver:
    @pytest.mark.asyncio
    async def test_the_catalogue_is_handed_over_as_keycrm_served_it(self, monkeypatch):
        """The worker reads the payloads; Python reads nothing out of them.
        Kills: a reading in place of the payload, or part of the catalogue."""
        from core.store import AnalyticsStore

        handed = []

        async def hand_over(landing, payloads):
            handed.append((landing, payloads))
            return {landing: len(payloads)}

        monkeypatch.setattr(k2_executor, "hand_over", hand_over)
        store = AnalyticsStore()
        assert await store.upsert_products(PRODUCTS) == 2
        assert await store.upsert_categories(CATEGORIES) == 2
        assert handed == [("products", PRODUCTS), ("categories", CATEGORIES)]

    @pytest.mark.asyncio
    async def test_an_empty_payload_is_no_catalogue(self, monkeypatch):
        """Written, it would stamp an empty catalogue as the whole one, and
        every product would read as retired."""
        from core.store import AnalyticsStore

        monkeypatch.setattr(k2_executor, "hand_over", AsyncMock(
            side_effect=AssertionError("an empty catalogue handed over")))
        store = AnalyticsStore()
        assert await store.upsert_products([]) == 0
        assert await store.upsert_categories([]) == 0


# ─── the registry (T-4, T-5) ─────────────────────────────────────────────────


class TestTheRegistrySeesIt:
    def test_it_declares_both_tables_and_both_watermarks(self):
        assert chain.CHAIN_TABLES == ("bronze.products", "bronze.categories")
        assert chain.CHAIN_SYNC_KEYS == ("last_sync_products", "last_sync_categories")
        assert chain in write_chains.WRITE_CHAINS
        assert write_chains.chain_name(chain) == chain.CHAIN

    def test_the_watermarks_are_this_chains_and_move_with_it(self):
        for key in chain.CHAIN_SYNC_KEYS:
            assert write_chains.chain_for_sync_key(key) is chain
        assert set(chain.CHAIN_SYNC_KEYS) <= write_chains.sync_keys()


# ─── the record of the chain's writes ────────────────────────────────────────


class TestTheRecordOfTheChainsWrites:
    """What `writes:<table>` holds, as the standing watch reads it. The worker
    keeps it (`rust/crates/ks-worker/src/k2_catalogue.rs`)."""

    def test_it_reads_what_the_worker_stores(self):
        record = catalogue_record.parse_record('{"stamps": [3, 1, 2], "previous": 7}')
        assert record == catalogue_record.WriteRecord(stamps=frozenset({1, 2, 3}), previous=7)
        # The record of a table before its first write.
        assert catalogue_record.parse_record('{"stamps": [], "previous": null}') == \
            catalogue_record.WriteRecord()

    @pytest.mark.parametrize("value", [
        "not json", "[]", "null", '{"previous": 1}', '{"stamps": "1,2"}',
        '{"stamps": [1, "2"]}', '{"stamps": [true]}', '{"stamps": [1.5]}',
        '{"stamps": [], "previous": "1"}', '{"stamps": [], "previous": false}',
    ])
    def test_anything_else_is_unreadable_never_a_guess(self, value):
        with pytest.raises(catalogue_record.WriteRecordUnreadable):
            catalogue_record.parse_record(value)

    def test_one_key_per_table_beside_the_owner_rows(self):
        keys = {catalogue_record.record_key(t) for t in chain.CHAIN_TABLES}
        assert keys == {"writes:bronze.products", "writes:bronze.categories"}
        assert not keys & {chain_latch.owner_key(t) for t in chain.CHAIN_TABLES}
        assert not keys & set(chain.CHAIN_SYNC_KEYS)


# ─── the catalogue's history: one switch, one stamp ──────────────────────────


HISTORY = json.loads((ROOT / "rust" / "contract" / "products.json").read_text(
    encoding="utf-8"))["capture"]


class TestTheHistoryTheWorkerKeeps:
    """`app.catalogue_versions` is the worker's; Python judges its stamp and
    shares its switch. The worker is held to the same section of its contract
    (`k2_products_contract.rs`)."""

    def test_the_watch_reads_the_row_and_the_mark_the_worker_stamps(self):
        """Kills: a row or a mark renamed on one side — the history's failures
        would then be nobody's, or a refusal a plain failure."""
        assert analytics_captures.state_row(HISTORY["table"]) == HISTORY["state_row"]
        assert analytics_captures.SELF_CHECK_MARK == HISTORY["self_check_mark"]
        assert all(refusal["stamped"].startswith(analytics_captures.SELF_CHECK_MARK)
                   for refusal in HISTORY["refusals"])

    def test_one_switch_stops_every_history_whoever_keeps_it(self, monkeypatch):
        """Kills: a word one side reads as off and the other as on — some
        histories would run on while the watch says all are stopped."""
        assert analytics_captures.SWITCH_ENV == HISTORY["switch"]["env"]
        for raw, on in HISTORY["switch"]["cases"]:
            monkeypatch.setenv(analytics_captures.SWITCH_ENV, raw)
            assert analytics_captures.captures_on() is on, repr(raw)


# ─── only the two full-catalogue sync sites hand one over (T-6) ─────────────


def _calls(tree, attr):
    """`{function name: node}` of every function whose body calls `.attr(`."""
    found = {}
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for sub in ast.walk(node):
            if (isinstance(sub, ast.Call) and isinstance(sub.func, ast.Attribute)
                    and sub.func.attr == attr):
                found.setdefault(node.name, []).append(sub)
    return found


def _walk_callers(attr):
    """`{(file, function)}` calling `<x>.attr(...)` in core/, web/, scripts/."""
    return {(str(path.relative_to(ROOT)), name)
            for base in ("core", "web", "scripts")
            for path in (ROOT / base).rglob("*.py")
            for name in _calls(ast.parse(path.read_text(encoding="utf-8")), attr)}


class TestTheFullCatalogueContract:
    """Every write stamps the watermark that says "the whole catalogue landed
    at this instant", so handing over part of it would make every row it left
    out read as retired. Walked, never listed: a new caller fails here."""

    @pytest.mark.parametrize("attr,sites", [
        ("upsert_products", {("core/sync_service.py", "full_sync"),
                             ("core/sync_service.py", "_catalogue_step_postgres")}),
        ("upsert_categories", {("core/sync_service.py", "full_sync"),
                               ("core/sync_service.py", "_load_dictionary")}),
    ])
    def test_the_repository_is_reached_from_the_full_catalogue_sites_alone(self, attr, sites):
        callers = _walk_callers(attr)
        assert callers == sites, callers


# ─── full_sync contains this chain only (T-8) ────────────────────────────────


class _Client:
    async def paginate(self, endpoint, params=None, page_size=50):
        if endpoint == "products":
            yield PRODUCTS
        elif endpoint == "products/categories":
            yield CATEGORIES
        return


class _SyncStore:
    """Everything `full_sync` asks of the store, recorded; the catalogue's
    writes raise what the test says."""

    def __init__(self, *, categories=None, products=None):
        self.raises = {"categories": categories, "products": products}
        self.stamped = []

    async def upsert_categories(self, rows):
        if self.raises["categories"]:
            raise self.raises["categories"]
        return len(rows)

    async def upsert_expense_types(self, rows):
        return len(rows)

    async def upsert_products(self, rows):
        if self.raises["products"]:
            raise self.raises["products"]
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
        return datetime(2026, 9, 20, tzinfo=UTC)

    async def checkpoint(self):
        return None


async def _full_sync(store):
    from core import sync_service as sync_module

    service = sync_module.SyncService(store)
    service.sync_managers = AsyncMock(return_value=0)
    service.sync_offers = AsyncMock(return_value=0)
    service.sync_stocks = AsyncMock(return_value=0)
    service._fetch_orders_with_date_filter = AsyncMock(return_value=[])

    async def _client():
        return _Client()

    with patch.object(sync_module, "get_async_client", new=_client), \
         patch("core.pg_landing._record_failure", new=AsyncMock(return_value=True)) as rec:
        return await service.full_sync(days_back=30), rec


class TestFullSyncContainsThisChainOnly:
    @pytest.mark.asyncio
    async def test_a_categories_failure_leaves_its_watermark(self):
        store = _SyncStore(categories=ConnectionRefusedError("postgres is down"))
        stats, rec = await _full_sync(store)
        assert "ConnectionRefusedError" in stats["categories_error"]
        assert store.stamped == ["expense_types", "products", "orders"]
        rec.assert_awaited_once()
        assert rec.await_args.args[0] == "bronze.categories"

    @pytest.mark.asyncio
    async def test_a_products_failure_leaves_its_watermark(self):
        store = _SyncStore(products=k2_executor.BatchRefused(
            "products", 7, "bronze.products id 3: name is NULL"))
        stats, _ = await _full_sync(store)
        assert "BatchRefused" in stats["products_error"]
        assert store.stamped == ["categories", "expense_types", "orders"]


# ─── the incremental tick survives the chain (T-9) ──────────────────────────


@pytest_asyncio.fixture
async def real_store(tmp_path):
    from core.store import AnalyticsStore

    s = AnalyticsStore()
    yield s


def _tick(monkeypatch, store, *, handed=None):
    """The REAL `incremental_sync` over the real store, with KeyCRM, the other
    steps and the worker's answer (`handed`) faked. Orders, managers, buyers
    and inventory are all due, so each can be seen to run."""
    from core import sync_service as mod
    from core.sync_service import SyncService

    endpoints = []

    class _KeyCRM:
        async def paginate(self, endpoint, params=None, page_size=50):
            endpoints.append(endpoint)
            yield PRODUCTS

    monkeypatch.setattr(mod, "get_async_client", AsyncMock(return_value=_KeyCRM()))
    svc = SyncService(store=store)
    svc._should_skip_sync = lambda: (False, None)
    svc._fetch_orders_with_date_filter = AsyncMock(return_value=[])
    svc.sync_managers = AsyncMock(return_value=0)
    svc.sync_missing_buyers = AsyncMock(return_value=0)
    svc.sync_offers = AsyncMock(return_value=5)
    svc.sync_stocks = AsyncMock(return_value=7)
    monkeypatch.setattr(store, "refresh_sku_inventory_status", AsyncMock(return_value=0))
    monkeypatch.setattr(store, "record_sku_inventory_snapshot", AsyncMock())
    monkeypatch.setattr(store, "record_inventory_snapshot", AsyncMock())
    writer = handed or AsyncMock(return_value={"products": 2})
    monkeypatch.setattr(k2_executor, "hand_over", writer)
    # The other chains' steps, each the one entry the tick reaches it by
    # since step 14's S14-11 (every chain writes Postgres, asking nothing).
    # Their watermarks are not the catalogue's, so they never read the
    # `get_value` a test breaks: only `products` and `categories` go through.
    real_get = store.get_last_sync_time

    async def get_last_sync_time(key="orders"):
        if key in ("products", "categories"):
            return await real_get(key)
        return None

    monkeypatch.setattr(store, "get_last_sync_time", get_last_sync_time)
    svc._orders_step = AsyncMock(return_value=[])
    svc._managers_step_postgres = AsyncMock(return_value=0)
    svc._dictionaries_step = AsyncMock()
    svc._inventory_step_postgres = AsyncMock()
    return svc, endpoints, writer


def _rest_of_the_tick_ran(svc):
    svc._orders_step.assert_awaited()
    svc._managers_step_postgres.assert_awaited()
    svc._dictionaries_step.assert_awaited()
    svc.sync_missing_buyers.assert_awaited()
    svc._inventory_step_postgres.assert_awaited()


class TestTheTickSurvivesTheChain:

    @pytest.mark.asyncio
    async def test_postgres_down_at_the_watermark_costs_the_step_alone(
            self, monkeypatch, real_store):
        svc, endpoints, writer = _tick(monkeypatch, real_store)
        with patch("core.pg_chain_watermarks.get_value",
                   new=AsyncMock(side_effect=OSError("connection refused"))):
            await svc.incremental_sync()

        _rest_of_the_tick_ran(svc)
        assert "products" not in endpoints
        assert svc.catalogue_step.last_error == "OSError"

    @pytest.mark.asyncio
    async def test_a_watermark_read_that_never_answers_is_bounded_and_cancelled(
            self, monkeypatch, real_store):
        """A paused Postgres answers nothing at all, which is not an error:
        unbounded, the read would hold the tick — and the heavy-job lock, and
        the orders behind it — for ever (hazard F1; review mutation M-u)."""
        import asyncio

        from core import sync_service as mod

        monkeypatch.setattr(mod, "CATALOGUE_WATERMARK_TIMEOUT_S", 0.05)
        svc, endpoints, writer = _tick(monkeypatch, real_store)
        cancelled = asyncio.Event()

        async def never_answers(key):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise

        with patch("core.pg_chain_watermarks.get_value", new=never_answers):
            tick = asyncio.ensure_future(svc.incremental_sync())
            done, _ = await asyncio.wait({tick}, timeout=5)
            if not done:
                tick.cancel()
                await asyncio.gather(tick, return_exceptions=True)
                pytest.fail("the tick waited on the products watermark without a bound")
            tick.result()

        _rest_of_the_tick_ran(svc)
        assert "products" not in endpoints
        writer.assert_not_called()
        assert svc.catalogue_step.last_error == "TimeoutError"
        assert svc._catalogue_retry_in() is not None
        await asyncio.wait_for(cancelled.wait(), 1)          # not left running

    @pytest.mark.asyncio
    async def test_a_failed_write_holds_the_watermark_and_stamps_the_mirror_state(
            self, monkeypatch, real_store):
        svc, endpoints, writer = _tick(
            monkeypatch, real_store,
            handed=AsyncMock(side_effect=ConnectionRefusedError("gone")))
        setter = AsyncMock()
        with patch("core.pg_chain_watermarks.get_value", new=AsyncMock(return_value=None)), \
             patch("core.pg_chain_watermarks.set_value", new=setter), \
             patch("core.pg_landing._record_failure", new=AsyncMock(return_value=True)) as rec:
            await svc.incremental_sync()

        _rest_of_the_tick_ran(svc)
        assert endpoints == ["products"]
        assert not [c for c in setter.await_args_list if c.args[0] == "last_sync_products"]
        rec.assert_awaited_once()
        assert rec.await_args.args[0] == "bronze.products"
        assert svc.catalogue_step.last_error == "ConnectionRefusedError"

    @pytest.mark.asyncio
    async def test_inside_the_window_it_asks_keycrm_and_postgres_nothing(
            self, monkeypatch, real_store):
        svc, endpoints, _ = _tick(monkeypatch, real_store)
        getter = AsyncMock(side_effect=OSError("connection refused"))
        with patch("core.pg_chain_watermarks.get_value", new=getter):
            await svc.incremental_sync()
            assert getter.await_count == 1
            await svc.incremental_sync()
        assert getter.await_count == 1, "the retry window let the watermark read through"
        assert "products" not in endpoints
        assert svc._inventory_step_postgres.await_count == 2   # the rest of each tick ran

    @pytest.mark.asyncio
    async def test_after_the_window_a_success_writes_stamps_and_closes_it(
            self, monkeypatch, real_store):
        svc, endpoints, writer = _tick(monkeypatch, real_store)
        setter = AsyncMock()
        with patch("core.pg_chain_watermarks.get_value",
                   new=AsyncMock(side_effect=[OSError("down"), None])), \
             patch("core.pg_chain_watermarks.set_value", new=setter):
            await svc.incremental_sync()
            svc._catalogue_retry_at = time.monotonic() - 1
            await svc.incremental_sync()

        writer.assert_awaited_once_with("products", PRODUCTS)
        assert [c.args[0] for c in setter.await_args_list].count("last_sync_products") == 1
        assert svc.catalogue_step.failures_since_ok == 0
        assert svc._catalogue_retry_in() is None

    @pytest.mark.asyncio
    async def test_a_success_tells_the_dashboard_and_a_failure_does_not(
            self, monkeypatch, real_store):
        """The websocket `products_synced` broadcast rides PRODUCTS_SYNCED,
        and only for a catalogue that landed (review mutation R-T9g)."""
        from core import sync_service as mod
        from core.events import SyncEvent

        emitted = []

        async def emit(event, data=None):
            emitted.append((event, data))

        monkeypatch.setattr(mod.events, "emit", emit)
        svc, endpoints, writer = _tick(monkeypatch, real_store)
        with patch("core.pg_chain_watermarks.get_value", new=AsyncMock(return_value=None)), \
             patch("core.pg_chain_watermarks.set_value", new=AsyncMock()):
            await svc.incremental_sync()
        assert (SyncEvent.PRODUCTS_SYNCED, {"count": 2}) in emitted

        emitted.clear()
        svc, endpoints, writer = _tick(
            monkeypatch, real_store,
            handed=AsyncMock(side_effect=ConnectionRefusedError("gone")))
        with patch("core.pg_chain_watermarks.get_value", new=AsyncMock(return_value=None)), \
             patch("core.pg_landing._record_failure", new=AsyncMock(return_value=True)):
            await svc.incremental_sync()
        assert SyncEvent.PRODUCTS_SYNCED not in [e for e, _ in emitted]

    @pytest.mark.asyncio
    async def test_not_due_it_fetches_nothing(self, monkeypatch, real_store):
        svc, endpoints, writer = _tick(monkeypatch, real_store)
        recent = datetime.now(UTC) - timedelta(minutes=5)
        with patch("core.pg_chain_watermarks.get_value", new=AsyncMock(return_value=recent)):
            await svc.incremental_sync()
        assert endpoints == [] and not writer.await_count
        assert svc.catalogue_step.failures_since_ok == 0


# ─── the standing watch (T-10) ───────────────────────────────────────────────

W = datetime(2026, 9, 30, 8, tzinfo=UTC)
LATCHED = datetime(2026, 9, 29, 9, tzinfo=UTC)


def _table(name="bronze.products", **kw):
    base = dict(table=name, rows=1004, last_ok_at=W, last_rows=1003, current=1003,
                retired=1, around=0, retired_sample=(1055,))
    base.update(kw)
    return inv.CatalogueTable(**base)


def _facts(*tables, latched_at=LATCHED):
    return inv.Facts(watched=(chain.CHAIN,),
                     catalogue=inv.Catalogue(tables=tables, latched_at=latched_at))


def _names(issues):
    return {(i.check_name, i.severity.value) for i in issues}


class TestTheStandingWatch:
    def test_the_chain_has_a_reader_and_a_field(self):
        assert inv._reader_groups()[chain.CHAIN] == "catalogue"

    def test_production_today_is_one_retired_product_and_nothing_else(self):
        issues = inv.check_chain_invariants(_facts(
            _table(), _table("bronze.categories", rows=28, last_rows=28, current=28,
                             retired=0, retired_sample=())))
        assert _names(issues) == {(inv.CATALOGUE_RETIRED, "INFO")}
        (issue,) = issues
        assert issue.sample_ids == (1055,) and issue.count == 1

    def test_an_empty_table_is_critical(self):
        (issue,) = inv.check_chain_invariants(_facts(_table(rows=0, current=0, retired=0)))
        assert (issue.check_name, issue.severity.value) == (inv.CATALOGUE_EMPTY, "CRITICAL")

    def test_a_row_written_after_the_last_full_write_is_critical_with_ids(self):
        issues = inv.check_chain_invariants(_facts(
            _table(current=1002, around=1, around_sample=(7,), retired=1)))
        assert (inv.CATALOGUE_WRITTEN_AROUND, "CRITICAL") in _names(issues)
        (around,) = [i for i in issues if i.check_name == inv.CATALOGUE_WRITTEN_AROUND]
        assert around.sample_ids == (7,)

    def test_once_the_chain_wrote_it_names_the_record_not_the_watermark(self):
        (around,) = [i for i in inv.check_chain_invariants(_facts(
            _table(current=1002, around=1, around_sample=(777,), recorded=True)))
            if i.check_name == inv.CATALOGUE_WRITTEN_AROUND]
        assert "none of the chain's recorded writes" in around.description
        assert "stands until" in around.description

    def test_lost_counts_the_rows_written_round_it_as_still_there(self):
        """The stray-update probe: one served row re-stamped by somebody else
        is `around`, not lost. Counting lost as `last_rows - current` would
        call it lost too."""
        issues = inv.check_chain_invariants(_facts(
            _table(current=1002, around=1, around_sample=(7,))))
        assert inv.CATALOGUE_ROWS_LOST not in {i.check_name for i in issues}

    def test_a_deleted_served_row_is_lost_once_the_chain_wrote(self):
        issues = inv.check_chain_invariants(_facts(_table(rows=1003, current=1002)))
        (lost,) = [i for i in issues if i.check_name == inv.CATALOGUE_ROWS_LOST]
        assert (lost.severity.value, lost.count) == ("CRITICAL", 1)

    def test_retired_is_strictly_before_the_last_write(self):
        """A row that carries the instant exactly is current, not retired:
        the boundary is `<`, judged by the SQL, and the verdict takes its
        count."""
        assert inv.check_chain_invariants(_facts(_table(retired=0, retired_sample=()))) == []

    def test_a_short_write_is_a_warning(self):
        """104 rows the write before carried, left out by the last one."""
        issues = inv.check_chain_invariants(_facts(
            _table(rows=1004, current=900, last_rows=900, retired=104,
                   retired_sample=tuple(range(10)), recorded=True, dropped=104,
                   dropped_sample=tuple(range(10)))))
        assert (inv.CATALOGUE_SHORT_WRITE, "WARN") in _names(issues)
        (short,) = [i for i in issues if i.check_name == inv.CATALOGUE_SHORT_WRITE]
        assert short.count == 104

    def test_retirements_accumulated_over_many_writes_are_not_one(self):
        """The review's ratchet: 104 of 1004 retired one at a time is every
        product KeyCRM ever dropped, not what the last write left out. The old
        share, `retired / rows`, warned after every complete write from here
        on and no write could clear it."""
        issues = inv.check_chain_invariants(_facts(
            _table(rows=1004, current=900, last_rows=900, retired=104,
                   retired_sample=tuple(range(10)), recorded=True, dropped=1,
                   dropped_sample=(42,))))
        assert _names(issues) == {(inv.CATALOGUE_RETIRED, "INFO")}

    def test_a_few_retired_categories_are_not_a_short_write(self):
        """Two of 28 in one week is 7% and ordinary: the floor in rows keeps
        the small table from warning on it."""
        issues = inv.check_chain_invariants(_facts(_table(
            "bronze.categories", rows=28, last_rows=26, current=26, retired=2,
            retired_sample=(3, 4), recorded=True, dropped=2, dropped_sample=(3, 4))))
        assert _names(issues) == {(inv.CATALOGUE_RETIRED, "INFO")}

    def test_no_full_write_recorded_is_unwatched_not_clean(self):
        (issue,) = inv.check_chain_invariants(_facts(_table(last_ok_at=None, last_rows=None)))
        assert issue.check_name == inv.UNWATCHED and "bronze.products" in issue.description
        assert inv.unverified_conditions([issue]) == sorted(inv.CONDITIONS)

    def test_an_unreadable_group_is_unwatched_and_holds_every_condition(self):
        facts = inv.Facts(watched=(chain.CHAIN,), catalogue=inv.Unwatched("no table"))
        (issue,) = inv.check_chain_invariants(facts)
        assert issue.check_name == inv.UNWATCHED and chain.CHAIN in issue.description


# ─── /api/health publishes the step (§3.11) ──────────────────────────────────

@pytest.fixture
def health():
    """The health module: its `write_chains` block is the steps' recorders and
    the spools alone, asking no Postgres."""
    from web.routes.api import health as module

    return module


class TestHealthPublishesTheStep:
    @pytest.mark.asyncio
    async def test_it_sits_under_chain_6s_entry_with_the_class_never_the_text(
            self, health, monkeypatch):
        from types import SimpleNamespace

        from core import sync_service as sync_mod

        mine = sync_mod.InventoryStepState()
        mine.failed("products", OSError("password authentication failed for user ks_app"))
        theirs = sync_mod.InventoryStepState()
        service = SimpleNamespace(catalogue_step_health=lambda: mine.published(599),
                                  inventory_step_health=lambda: theirs.published(None))
        monkeypatch.setattr(sync_mod, "get_sync_service", AsyncMock(return_value=service))

        block = await health._write_chains_block()

        step = block[chain.CHAIN]["sync_step"]
        assert step["failures_since_ok"] == 1 and step["last_failed_step"] == "products"
        assert step["last_error"] == "OSError" and step["retry_in_s"] == 599
        assert "password" not in str(block)                 # the class, never the text
        # Each chain reads its own recorder: chain 1's stays clean.
        assert block["pg_inventory_write"]["sync_step"]["failures_since_ok"] == 0
        # No flag field beside it since S14-11.
        assert set(block[chain.CHAIN]) == {"sync_step"}

    @pytest.mark.asyncio
    async def test_no_sync_service_is_null_not_empty(self, health, monkeypatch):
        from core import sync_service as sync_mod

        monkeypatch.setattr(sync_mod, "get_sync_service",
                            AsyncMock(side_effect=RuntimeError("no store")))
        assert (await health._write_chains_block())[chain.CHAIN]["sync_step"] is None

    @pytest.mark.asyncio
    async def test_the_service_records_what_the_step_publishes(self):
        from core import sync_service as sync_mod

        svc = sync_mod.SyncService.__new__(sync_mod.SyncService)
        svc.catalogue_step = sync_mod.InventoryStepState()
        svc._catalogue_retry_at = 0.0
        assert svc.catalogue_step_health()["retry_in_s"] is None
        svc._catalogue_step_failed(ConnectionRefusedError("refused"))
        published = svc.catalogue_step_health()
        assert published["last_error"] == "ConnectionRefusedError"
        assert 0 < published["retry_in_s"] <= sync_mod.CATALOGUE_RETRY_AFTER_S + 1
