"""A window of orders nothing could read fails the order step (AR-02).

L1-01 made one KeyCRM order the parse cannot read cost that order and not the
window: it is refused by id and the rest lands. The review of it found the
other side. When the parse can read **none** of the window — KeyCRM changed a
field's shape for every order, or a parser defect shipped — the step wrote
nothing, reported success, moved `last_sync_orders` past every order and kept
`orders_sync_failing` quiet; before L1-01 the same window raised a TypeError
on every tick and paged within fifteen minutes.

So a window that landed nothing (no order written or found unchanged, no
expense) and in which the parse refused orders is `OrdersRefused`: the step
fails, the watermark holds. A window that landed something keeps the
per-order skip, and one whose every order Postgres would refuse is a success
counted in `last_refused`. Driven through `SyncService._orders_step` over the
Rust worker's answer to the batch, given here;
`tests/integration/test_orders_poison_payload.py` runs the tick and the
canary against a real Postgres.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

pytestmark = pytest.mark.usefixtures("the_worker_stands_in")

UTC = timezone.utc
NOW = datetime.now(UTC).replace(microsecond=0)


def _payload(oid: int) -> dict:
    stamp = (NOW - timedelta(minutes=5)).isoformat()
    return {
        "id": oid, "source_id": 1, "status_id": 12, "status_group_id": 4,
        "grand_total": "100.00", "ordered_at": stamp, "created_at": stamp,
        "updated_at": stamp, "buyer": {"id": 1}, "manager": {"id": 4},
        "manager_comment": None, "promocode": None,
        "products": [{"name": "x", "quantity": 1, "price_sold": "100.00",
                      "offer": {"product_id": 7}}],
        "expenses": [],
    }


def _service(monkeypatch, *refused, unchanged=0, unparseable=0):
    """The step over a window of three orders, and the worker's answer to it:
    `refused` by id and why, `unparseable` of them by the parse, `unchanged`
    in their state, nothing written."""
    from core import k2_executor
    from core.sync_service import SyncService

    answer = {"orders": unchanged, "changed_ids": [], "skipped_unchanged": unchanged,
              "failed": len(refused), "deferred_to_full_sync": 0,
              "refused_orders": [list(r) for r in refused], "unparseable": unparseable,
              "expenses_deleted": 0, "expenses": 0}
    store = MagicMock()
    store.get_last_sync_time = AsyncMock(return_value=NOW - timedelta(minutes=30))
    store.set_last_sync_time = AsyncMock()
    svc = SyncService(store)
    monkeypatch.setattr(SyncService, "_fetch_orders_with_date_filter",
                        AsyncMock(return_value=[_payload(1), _payload(2), _payload(3)]))
    monkeypatch.setattr(k2_executor, "hand_over", AsyncMock(return_value=answer))
    return svc, store


UNREAD = tuple((oid, "unparseable: price_sold") for oid in (1, 2, 3))


class TestTheOrderStep:
    @pytest.mark.asyncio
    async def test_a_window_nothing_could_read_fails_and_holds_the_watermark(self, monkeypatch):
        """Mutation: drop the `OrdersRefused` raise from `_orders_step` — it
        returns, and `last_sync_orders` moves past three orders nobody wrote."""
        from core.sync_service import OrdersRefused

        svc, store = _service(monkeypatch, *UNREAD, unparseable=3)
        with pytest.raises(OrdersRefused, match="none of the 3"):
            await svc._orders_step(MagicMock(), {"orders": 0, "expenses": 0})
        store.set_last_sync_time.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_one_order_landed_and_the_rest_is_skipped_by_id(self, monkeypatch):
        """L1-01 stands: the window moves on past an order it could not read."""
        svc, store = _service(monkeypatch, *UNREAD[1:], unchanged=1, unparseable=2)
        await svc._orders_step(MagicMock(), {"orders": 0, "expenses": 0})
        store.set_last_sync_time.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_window_postgres_would_refuse_whole_is_a_success(self, monkeypatch):
        """Read by the parse and refused for a value the tables do not take:
        a success counted in `last_refused`. Mutation: raise on any window
        that landed nothing."""
        svc, store = _service(monkeypatch, *(
            (oid, "manager_comment carries a NUL byte") for oid in (1, 2, 3)))
        await svc._orders_step(MagicMock(), {"orders": 0, "expenses": 0})
        store.set_last_sync_time.assert_awaited_once()
        assert svc._last_refused == 3

    @pytest.mark.asyncio
    async def test_the_tick_counts_it_as_a_failure(self, monkeypatch):
        """Through `incremental_sync`: counted, recorded in `meta.mirror_state`
        by class, and the canary's three-in-a-row pages."""
        from bot.canary import check_orders_sync_chain
        from core import sync_service as ss

        svc, store = _service(monkeypatch, *UNREAD, unparseable=3)
        monkeypatch.setattr(ss, "get_async_client", AsyncMock(return_value=MagicMock()))
        for step in ("_catalogue_step_postgres", "_inventory_step_postgres"):
            monkeypatch.setattr(ss.SyncService, step, AsyncMock())
        monkeypatch.setattr(ss.SyncService, "_managers_step_postgres", AsyncMock(return_value=0))
        monkeypatch.setattr(ss.SyncService, "_buyers_retry_in", lambda self: 60)
        recorded = AsyncMock()
        monkeypatch.setattr(ss.SyncService, "_record_orders_failure", recorded)
        for _ in range(3):
            svc._last_sync_time = None          # no adaptive skip
            await svc.incremental_sync()
        step = svc.orders_step.published()
        assert (step["consecutive_failures"], step["last_error_class"]) == (3, "OrdersRefused")
        assert [type(c.args[0]).__name__ for c in recorded.await_args_list] == ["OrdersRefused"] * 3
        store.set_last_sync_time.assert_not_awaited()
        pages = check_orders_sync_chain({"write_chains": {"pg_orders_write": {"sync_step": step}}})
        assert [key for key, _ in pages] == ["orders_sync_failing"]
