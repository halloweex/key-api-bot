"""К2 step 5b in the sync's steps: while a landing has a batch the Rust
worker has not answered, its step skips the tick — no KeyCRM fetch, no
failure, no retry window, the watermark where it was — and the data is
fetched again once the batch is written (core/k2_executor.py). A refusal is
a failure. Stores and KeyCRM stood in for; the database's half is
tests/integration/test_rust_k2_live.py."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core import k2_executor
from core import sync_service as ss
from core.pg_orders_write import UpsertResult
from core.sync_service import SyncService

STALE = datetime.now(timezone.utc) - timedelta(days=1)


def _waits(landing: str) -> k2_executor.BatchWaits:
    return k2_executor.BatchWaits(landing, 7, journalled=False, waited_s=40.0)


def _waiting(*landings: str):
    """`k2_executor.waiting`, saying a batch of each of `landings` waits."""
    async def waiting(landing: str):
        return _waits(landing) if landing in landings else None
    return waiting


def _keycrm_never_asked(monkeypatch) -> AsyncMock:
    asked = AsyncMock(side_effect=AssertionError("KeyCRM asked while a batch waits"))
    monkeypatch.setattr(ss, "get_async_client", asked)
    return asked


def _store(**writes) -> SimpleNamespace:
    return SimpleNamespace(get_last_sync_time=AsyncMock(return_value=STALE),
                           set_last_sync_time=AsyncMock(), **writes)


# ─── Asked before the fetch ─────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_the_managers_step_skips_before_keycrm(monkeypatch):
    monkeypatch.setattr(k2_executor, "waiting", _waiting("managers"))
    _keycrm_never_asked(monkeypatch)
    svc = SyncService(store=_store(upsert_managers=AsyncMock()))  # type: ignore[arg-type]
    assert await svc.sync_managers() == 0
    assert svc._managers_retry_in() is None
    assert svc.managers_step.published(None)["failures_since_ok"] == 0
    svc.store.set_last_sync_time.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_buyers_step_skips_before_selecting(monkeypatch):
    monkeypatch.setattr(k2_executor, "waiting", _waiting("buyers"))
    _keycrm_never_asked(monkeypatch)
    store = _store(get_missing_buyer_ids=AsyncMock(side_effect=AssertionError("selected")))
    svc = SyncService(store=store)  # type: ignore[arg-type]
    assert await svc.sync_missing_buyers() == 0
    assert svc._buyers_retry_in() is None
    assert svc.buyer_sync_state.consecutive_failures == 0
    store.set_last_sync_time.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("landing", ["offers", "stocks"])
async def test_the_inventory_step_skips_while_either_waits(monkeypatch, landing):
    """The stocks wait with the offers, whose map they read."""
    monkeypatch.setattr(k2_executor, "waiting", _waiting(landing))
    svc = SyncService(store=_store())  # type: ignore[arg-type]
    offers = AsyncMock(return_value=3)
    stocks = AsyncMock(side_effect=AssertionError("stocks fetched"))
    monkeypatch.setattr(svc, "sync_offers", offers)
    monkeypatch.setattr(svc, "_upsert_stocks_from_keycrm", stocks)
    stats = {"offers": 0, "stocks": 0}
    await svc._inventory_step_postgres(stats)
    assert offers.await_count == (0 if landing == "offers" else 1)
    assert svc._inventory_retry_in() is None
    assert svc.inventory_step.published(None)["failures_since_ok"] == 0


@pytest.mark.asyncio
async def test_the_products_step_skips_before_keycrm(monkeypatch):
    monkeypatch.setattr(k2_executor, "waiting", _waiting("products"))
    client = MagicMock()
    client.paginate = MagicMock(side_effect=AssertionError("KeyCRM asked"))
    svc = SyncService(store=_store(upsert_products=AsyncMock()))  # type: ignore[arg-type]
    with patch("core.pg_landing._record_failure", new=AsyncMock()) as stamp:
        await svc._catalogue_step_postgres(client, {"products": 0})
    stamp.assert_not_awaited()
    assert svc._catalogue_retry_in() is None


@pytest.mark.asyncio
async def test_the_orders_step_skips_before_its_watermark_and_keycrm(monkeypatch):
    monkeypatch.setattr(k2_executor, "waiting", _waiting("orders"))
    store = _store()
    svc = SyncService(store=store)  # type: ignore[arg-type]
    monkeypatch.setattr(SyncService, "_fetch_orders_with_date_filter",
                        AsyncMock(side_effect=AssertionError("KeyCRM asked")))
    with pytest.raises(k2_executor.BatchWaits):
        await svc._orders_step(MagicMock(), {"orders": 0, "expenses": 0})
    store.get_last_sync_time.assert_not_awaited()


# ─── Met at the hand-over ───────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_a_batch_left_at_the_hand_over_skips_the_managers_step(monkeypatch):
    monkeypatch.setattr(k2_executor, "waiting", _waiting())

    async def pages(*args, **kwargs):
        yield [{"id": 1, "name": "x"}]

    client = SimpleNamespace(paginate=pages)
    monkeypatch.setattr(ss, "get_async_client", AsyncMock(return_value=client))
    store = _store(upsert_managers=AsyncMock(side_effect=_waits("managers")),
                   update_manager_stats=AsyncMock())
    svc = SyncService(store=store)  # type: ignore[arg-type]
    assert await svc.sync_managers() == 0
    assert svc._managers_retry_in() is None
    store.set_last_sync_time.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_refusal_fails_the_step_as_a_failed_write_does(monkeypatch):
    monkeypatch.setattr(k2_executor, "waiting", _waiting())

    async def pages(*args, **kwargs):
        yield [{"id": 1, "name": "x"}]

    monkeypatch.setattr(ss, "get_async_client",
                        AsyncMock(return_value=SimpleNamespace(paginate=pages)))
    refused = k2_executor.BatchRefused("managers", 7, "the write failed")
    store = _store(upsert_managers=AsyncMock(side_effect=refused))
    svc = SyncService(store=store)  # type: ignore[arg-type]
    assert await svc.sync_managers() == 0
    assert svc._managers_retry_in() is not None
    store.set_last_sync_time.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_tick_neither_fails_the_orders_step_nor_moves_its_backoff(monkeypatch):
    """Kills: a worker restart paging `orders_sync_failing`, or a skipped
    tick read as a quiet one and backed off."""
    svc = SyncService(store=_store())  # type: ignore[arg-type]
    monkeypatch.setattr(ss, "get_async_client", AsyncMock(return_value=MagicMock()))
    for name in ("emit_sync_started", "emit_sync_completed", "emit_sync_failed"):
        monkeypatch.setattr(ss, name, AsyncMock())
    monkeypatch.setattr(svc, "_orders_step", AsyncMock(side_effect=_waits("orders")))
    for step in ("_catalogue_step_postgres", "_inventory_step_postgres"):
        monkeypatch.setattr(svc, step, AsyncMock())
    monkeypatch.setattr(svc, "_managers_step_postgres", AsyncMock(return_value=0))
    monkeypatch.setattr(svc, "_buyers_retry_in", lambda: 60)
    recorded, backoff = AsyncMock(), MagicMock()
    monkeypatch.setattr(svc, "_record_orders_failure", recorded)
    monkeypatch.setattr(svc, "_update_backoff", backoff)
    svc._should_skip_sync = lambda: (False, "")
    await svc.incremental_sync()
    recorded.assert_not_awaited()
    backoff.assert_not_called()
    assert svc.orders_step.published()["consecutive_failures"] == 0


# ─── The late answers ───────────────────────────────────────────────────────

def test_the_orders_a_late_answer_wrote_count_with_this_batch():
    import asyncio

    from core import k2_journal, pg_orders_write

    answer = {"orders": 2, "changed_ids": [5, 6], "skipped_unchanged": 0, "failed": 0,
              "deferred_to_full_sync": 0, "refused_orders": [], "unparseable": 0,
              "expenses_deleted": 0, "expenses": 0,
              k2_executor.LATE: [{"changed_ids": [6, 3]}, {"changed_ids": [9]}]}
    with patch.object(k2_executor, "hand_over", new=AsyncMock(return_value=answer)), \
            patch.object(k2_journal, "record", new=AsyncMock()), \
            patch.object(pg_orders_write, "upsert_orders_with_expenses",
                         new=AsyncMock(side_effect=AssertionError("Python wrote"))):
        result, expenses = asyncio.run(ss.land_orders([{"id": 5}]))
    assert isinstance(result, UpsertResult)
    assert result.changed_ids == [5, 6, 3, 9]
    assert (result.count, expenses) == (2, 0)
