"""К2's shadow end to end, on a real Postgres with the Rust worker (the plan,
revision 4, К2 step 3): Python's writers journal what they are handed
(`core/k2_journal.py`), the seed copies the live tables into the shadows, the
worker replays the journal (`ks-worker k2-replay`), and the night compares
the two (`core/rust_k2_shadow.py`), tolerance zero.

Every landing writes twice: once before the seed, which the seed's copy
carries and the worker never replays, and once after, which it does — a
renamed manager, a category the full listing no longer names, a changed
price, stock that moved, orders rewritten and force-refreshed, new buyers.
Then the night must find nothing, and must find a row broken on purpose.

The shadows are made by revision 0041; its grants are applied here, because
the harness makes the worker's login after the migrations. Every name and
payload is synthetic: the harnesses' own builders.
"""
from __future__ import annotations

import importlib
import json
import os
import subprocess
from typing import Any, Dict, List
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from core import k2_executor, k2_journal
from core import rust_k2_shadow as shadow
from tests import migration_replay as replay
from tests.helpers import worker_stand_in
from tests.integration import test_rust_k2_buyers as k2_buyers
from tests.integration import test_rust_k2_categories as k2_categories
from tests.integration import test_rust_k2_expense_types as k2_types
from tests.integration import test_rust_k2_managers as k2_managers
from tests.integration import test_rust_k2_offers as k2_offers
from tests.integration import test_rust_k2_orders as k2_orders
from tests.integration import test_rust_k2_products as k2_products
from tests.integration import test_rust_k2_stocks as k2_stocks
from tests.rust_k2_buyers_contract import buyer_payload, run_step

DSN = os.getenv("KS_PG_DSN")
pytestmark = [
    pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not os.getenv("KS_RUST_WORKER_BIN"),
        reason="needs the Rust worker (KS_RUST_WORKER_BIN): rust/harness/k2.sh runs it",
    ),
]

WORKER = "ks_rust_worker"
REVISION = replay.VERSIONS / "0041_k2_shadow.py"


def _owner_keys() -> List[str]:
    from core.pg_orders_write import CHAIN_TABLES

    return sorted({*k2_categories.CHAIN_KEYS, *k2_products.CHAIN_KEYS, *k2_offers.CHAIN_KEYS,
                   *k2_managers.OWNERS, *k2_buyers.OWNERS,
                   *(f"owner:{table}" for table in CHAIN_TABLES)})


async def _clean(pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM app.order_versions")
        await conn.execute(f"DELETE FROM {k2_buyers.VERDICTS}")
        for pair in shadow.PAIRS:
            await conn.execute(f"DELETE FROM {pair.live}")
            await conn.execute(f"DELETE FROM {pair.shadow}")
        await conn.execute(f"DELETE FROM {shadow.MOVEMENTS}")
        await conn.execute(f"DELETE FROM {shadow.MOVEMENTS_SHADOW}")
        await conn.execute(f"DELETE FROM {k2_journal.JOURNAL}")
        await conn.execute(f"DELETE FROM {k2_journal.PAYLOADS}")
        await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])",
                           [*_owner_keys(), shadow.SEED_KEY])
        await conn.execute(
            "DELETE FROM meta.mirror_state WHERE table_name LIKE 'rust_shadow.%' "
            "OR table_name = ANY($1::text[])", list(shadow.STATE_ROWS))
        await conn.execute(
            "DELETE FROM app.data_quality_issues WHERE run_id IN "
            "(SELECT run_id FROM app.data_quality_runs WHERE layer = $1)", shadow.LAYER)
        await conn.execute("DELETE FROM app.data_quality_runs WHERE layer = $1", shadow.LAYER)


@pytest_asyncio.fixture
async def stores(monkeypatch):
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=4)
    revision = replay.load(REVISION)
    async with pool.acquire() as conn:
        if await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            for grant in (*revision.SHADOW_GRANTS, *revision.JOURNAL_GRANTS):
                await conn.execute(grant)
    await _clean(pool)
    monkeypatch.setenv(k2_journal.SHADOW_ENV, "ch_sync,k2")
    monkeypatch.setattr(k2_executor, "hand_over", _journalled_and_written)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
            patch("core.pg.require_revision", new=AsyncMock()):
        yield pool
    await _clean(pool)
    await pool.close()


async def _journalled_and_written(landing: str, payloads: List[Any], *,
                                  force_update: bool = False,
                                  skip_products: bool = False) -> Dict[str, Any]:
    """A batch as the shadow's nights had it: journalled for the replay, then
    written by Python. Nothing in the app does either since step 5c."""
    await k2_journal.record(landing, payloads, force_update=force_update,
                            skip_products=skip_products)
    return await worker_stand_in.hand_over(landing, payloads, force_update=force_update,
                                           skip_products=skip_products)


def _replay() -> Dict[str, Any]:
    env = dict(os.environ)
    if os.getenv("KS_K2_WORKER_PG_DSN"):
        env["KS_PG_DSN"] = os.environ["KS_K2_WORKER_PG_DSN"]
    process = subprocess.run([os.environ["KS_RUST_WORKER_BIN"], "k2-replay"],
                             capture_output=True, text=True, timeout=300, env=env)
    assert process.returncode == 0, (process.stdout, process.stderr[-4000:])
    return json.loads(process.stdout)


async def _write_everything(phase: int) -> None:
    """Every landing through the path production takes, once per phase."""
    from core.store import AnalyticsStore
    from core.sync_service import SyncService

    store = AnalyticsStore()
    service = SyncService(store)
    types = k2_types._dictionary()
    staff = k2_managers._staff()
    tree = k2_categories._tree()
    catalogue = k2_products._catalogue()
    stocks = k2_stocks._stocks()
    orders = k2_orders._shop()
    for order in orders:
        if order["id"] % 5 == 1:
            order["expenses"] = [
                k2_orders._cost(order["id"] * 10 + 1, 50 + order["id"], expense_type_id=1,
                                description="Доставка", status="paid",
                                payment_date="2026-02-01T15:00:00+03:00"),
                k2_orders._cost(order["id"] * 10 + 2, 12.5, expense_type_id=2)]
    buyers = [buyer_payload(i) for i in range(6)]
    if phase == 1:
        for order in orders:
            if order.get("expenses") and order["id"] % 3 == 0:
                # One cost changed, the other no longer listed (O2 (a)).
                order["expenses"] = [{**order["expenses"][0], "amount": 99.99}]
        staff[0] = {**staff[0], "full_name": "Перейменований менеджер"}
        tree = tree[:-1]
        catalogue = [{**p, "price": 777.5} if i == 0 else p for i, p in enumerate(catalogue)]
        stocks = [{**s, "quantity": (s["quantity"] + 2) % 9} for s in stocks]
        orders = [{**o, "updated_at": "2026-03-01T12:00:00Z",
                   "products": [k2_orders._line(o["id"] * 100)]}
                  if o["id"] % 3 == 0 else o for o in orders]
        buyers = [buyer_payload(i) for i in range(6, 10)]
    await store.upsert_expense_types(types)
    await store.upsert_managers(staff)
    await store.upsert_categories(tree)
    await store.upsert_products(catalogue)
    await store.upsert_offers(k2_offers._offers())
    await store.upsert_stocks(stocks)
    await service._upsert_orders_with_expenses(orders)
    if phase == 1:
        refreshed = [{**o, "status_id": 19} for o in orders[:5]]
        await service._upsert_orders_with_expenses(refreshed, force_update=True,
                                                   skip_products=True)
    written = await run_step(buyers, _journalled_and_written)
    assert written.get("written"), written


async def _counts(pool) -> Dict[str, int]:
    async with pool.acquire() as conn:
        return {pair.shadow: int(await conn.fetchval(f"SELECT count(*) FROM {pair.shadow}"))
                for pair in shadow.PAIRS}


@pytest.mark.asyncio
async def test_the_journal_replayed_equals_what_python_wrote(stores):
    pool = stores
    await _write_everything(0)
    async with pool.acquire() as conn:
        before = await conn.fetchval(f"SELECT count(*) FROM {k2_journal.JOURNAL}")
    assert before >= 8, "every landing journals"

    seeded = await shadow.seed(freeze_wait_s=5)
    assert seeded["stamped_before_seed"] == before
    assert all(seeded["rows"][pair.live] for pair in shadow.PAIRS), seeded["rows"]

    await _write_everything(1)
    answer = _replay()
    assert answer["refused"] == 0 and answer["replayed"] >= 9, answer

    night = await shadow.judge(freeze_wait_s=5, drain_wait_s=5)
    assert night.unwatched == []
    assert night.compared == [p.live for p in shadow.PAIRS] + [shadow.MOVEMENTS]
    assert night.differences == [], night.differences
    assert night.movements["only_live"] == 0 and night.movements["only_shadow"] == 0
    assert night.movements["live_rows"] > 0, "the stocks moved after the seed"
    assert shadow.findings(night) == []
    assert all((await _counts(pool)).values())

    async with pool.acquire() as conn:
        carried = await conn.fetchval(
            "SELECT count(*) FILTER (WHERE c.mirrored_at = s.last_ok_at) "
            "FROM bronze.categories_rust c, meta.mirror_state s "
            "WHERE s.table_name = 'rust_shadow.bronze.categories'")
        product = await conn.fetchval("SELECT min(id) FROM bronze.products_rust")
        await conn.execute(
            "UPDATE bronze.products_rust SET name = name || ' (зламано)' WHERE id = $1", product)
    assert carried, "the replayed listing carried its categories"

    broken = await shadow.judge(freeze_wait_s=5, drain_wait_s=5)
    assert [(d.table, d.differ, d.missing, d.extra) for d in broken.differences] == [
        ("bronze.products", 1, 0, 0)]
    assert broken.differences[0].samples == (str(product),)

    result = await shadow.run_nightly(final=True, freeze_wait_s=5, drain_wait_s=5)
    assert result["findings"] == [shadow.DIFFERS], result
    async with pool.acquire() as conn:
        layer = await conn.fetchval(
            "SELECT count(*) FROM app.data_quality_runs WHERE layer = $1", shadow.LAYER)
    assert layer == 1
    again = await shadow.run_nightly(final=True, freeze_wait_s=5, drain_wait_s=5)
    assert again == {"skipped": "tonight's comparison is journalled"}


@pytest.mark.asyncio
async def test_a_batch_the_journal_lost_is_named_until_the_next_seed(stores, monkeypatch):
    await _write_everything(0)
    await shadow.seed(freeze_wait_s=5)
    monkeypatch.setattr(k2_journal, "MAX_BACKLOG", 0)
    from core.store import AnalyticsStore

    await AnalyticsStore().upsert_offers(k2_offers._offers())
    night = await shadow.judge(freeze_wait_s=5, drain_wait_s=5)
    assert [i.check_name for i in shadow.findings(night)] == [shadow.LOST]
    monkeypatch.setattr(k2_journal, "MAX_BACKLOG", 10_000)
    await shadow.seed(freeze_wait_s=5)
    assert shadow.findings(await shadow.judge(freeze_wait_s=5, drain_wait_s=5)) == []


@pytest.mark.asyncio
async def test_the_worker_replays_nothing_before_the_seed(stores):
    await _write_everything(0)
    assert _replay() == {"skipped": True, "reason": "unseeded"}
    async with stores.acquire() as conn:
        waiting = await conn.fetchval(
            f"SELECT count(*) FROM {k2_journal.JOURNAL} WHERE replayed_at IS NULL")
    assert waiting >= 8


@pytest.mark.asyncio
async def test_the_worker_reads_the_journal_and_stamps_it_and_nothing_else(stores):
    async with stores.acquire() as conn:
        if not await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            pytest.fail(f"{WORKER} is not here: the harness makes it from "
                        "deploy/rust/ks_rust_worker.sql")
        for table in (k2_journal.JOURNAL, k2_journal.PAYLOADS):
            for privilege in ("INSERT", "DELETE", "TRUNCATE"):
                assert not await conn.fetchval(
                    "SELECT has_table_privilege($1, $2, $3)", WORKER, table, privilege)
            assert await conn.fetchval(
                "SELECT has_table_privilege($1, $2, 'SELECT')", WORKER, table)
        for column, granted in (("replayed_at", True), ("answer", True), ("payloads", False),
                                ("landing", False)):
            assert await conn.fetchval(
                "SELECT has_column_privilege($1, $2, $3, 'UPDATE')",
                WORKER, k2_journal.JOURNAL, column) is granted, column
        for pair in shadow.PAIRS:
            for privilege in ("INSERT", "UPDATE", "DELETE"):
                assert not await conn.fetchval(
                    "SELECT has_table_privilege($1, $2, $3)", WORKER, pair.live, privilege)


def test_the_harness_runs_this_file():
    script = (replay.VERSIONS.parents[1] / "rust" / "harness" / "k2.sh").read_text()
    assert "tests/integration/test_rust_k2_shadow.py" in script
    assert importlib.import_module("tests.integration.test_rust_k2_shadow")
