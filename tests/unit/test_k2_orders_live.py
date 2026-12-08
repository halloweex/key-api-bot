"""К2 step 4 for chain 3, without services: the order steps' one write call
handing its batch to the Rust worker (`core.sync_service.land_orders`), and
the worker's answer read back as the writer's own return
(`core.pg_orders_write.result_of_live_answer`). The database's half — the
worker writing the batch live, every side effect compared with Python's — is
`tests/integration/test_rust_k2_live.py`. Each test names the mutation it
kills."""
from __future__ import annotations

import asyncio
import re
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import AsyncMock, patch

import pytest

from core import k2_executor, k2_journal, pg_orders_write
from core.pg_orders_write import (
    LIVE_ANSWER_KEYS, LiveAnswerUnreadable, UpsertResult, result_of_live_answer,
)

ROOT = Path(__file__).resolve().parents[2]
LIVE_RS = ROOT / "rust" / "crates" / "ks-worker" / "src" / "landing" / "orders" / "live.rs"
ORDERS_RS = ROOT / "rust" / "crates" / "ks-worker" / "src" / "landing" / "orders.rs"

ANSWER: Dict[str, Any] = {
    "orders": 3, "changed_ids": [7, 5], "skipped_unchanged": 1, "failed": 0,
    "deferred_to_full_sync": 2, "refused_orders": [], "unparseable": 0,
    "expenses_deleted": 4, "expenses": 6,
}


def _rust_keys() -> List[str]:
    """The answer's keys as the worker names them: `ANSWER_KEY` in
    `orders.rs`, then every `*_KEY` constant of `live.rs`, in order."""
    count = re.search(r'pub const ANSWER_KEY: &str = "(\w+)";', ORDERS_RS.read_text())
    assert count, "orders.rs lost ANSWER_KEY"
    rest = re.findall(r'pub const [A-Z_]+_KEY: &str = "(\w+)";', LIVE_RS.read_text())
    return [count.group(1), *rest]


def test_python_reads_every_key_the_worker_answers_and_no_other():
    """Kills: a key renamed on one side, which the step would then fail on
    every batch the worker wrote."""
    assert _rust_keys() == list(LIVE_ANSWER_KEYS)


def test_the_answer_never_carries_the_protocols_refusal():
    """Kills: the refused orders answered under `refused`, which the hand-over
    reads as a batch the worker left to Python — every batch would then be
    written twice, and counted as a fallback."""
    assert k2_executor.REFUSED not in LIVE_ANSWER_KEYS
    assert k2_executor.REFUSED not in _rust_keys()


def test_the_answer_is_the_writers_return():
    result, expenses = result_of_live_answer(ANSWER)
    assert result == UpsertResult(count=3, changed_ids=[7, 5], skipped_unchanged=1, failed=0,
                                  deferred_to_full_sync=2, refused=(), unparseable=0,
                                  expenses_deleted=4)
    assert expenses == 6
    refused = result_of_live_answer({**ANSWER, "failed": 1, "refused_orders": [[9, "why"]]})
    assert refused[0].refused == ((9, "why"),)


@pytest.mark.parametrize("answer", [
    {k: v for k, v in ANSWER.items() if k != "changed_ids"},
    {**ANSWER, "orders": "three"},
    {**ANSWER, "changed_ids": None},
    {**ANSWER, "refused_orders": [[1]]},
], ids=["a key missing", "a count that is no number", "no ids", "a refusal without why"])
def test_an_answer_this_build_does_not_read_fails_the_step(answer):
    """Kills: an answer read with a default, which would hand the step counts
    the worker never gave."""
    with pytest.raises(LiveAnswerUnreadable):
        result_of_live_answer(answer)


def _land(orders, **flags):
    from core.sync_service import land_orders

    return asyncio.run(land_orders(orders, **flags))


def test_a_batch_the_worker_wrote_is_neither_journalled_nor_written_again():
    """Kills: a switched batch also journalled for the shadow, or written by
    Python after the worker."""
    handed = AsyncMock(return_value=ANSWER)
    journal = AsyncMock()
    write = AsyncMock()
    with patch.object(k2_executor, "hand_over", new=handed), \
            patch.object(k2_journal, "record", new=journal), \
            patch.object(pg_orders_write, "upsert_orders_with_expenses", new=write):
        result, expenses = _land([{"id": 7}], force_update=True, skip_products=True)
    handed.assert_awaited_once_with("orders", [{"id": 7}], force_update=True, skip_products=True)
    journal.assert_not_awaited()
    write.assert_not_awaited()
    assert (result.changed_ids, expenses) == ([7, 5], 6)


def test_a_batch_left_to_python_is_journalled_and_written_with_its_flags():
    """Kills: the flags lost on the way to Python's own write after a
    refusal, or the shadow's journal skipped for it."""
    written = (UpsertResult(count=1, changed_ids=[7], skipped_unchanged=0, failed=0), 0)
    journal = AsyncMock()
    write = AsyncMock(return_value=written)
    with patch.object(k2_executor, "hand_over", new=AsyncMock(return_value=None)), \
            patch.object(k2_journal, "record", new=journal), \
            patch.object(pg_orders_write, "upsert_orders_with_expenses", new=write):
        assert _land([{"id": 7}], force_update=True) == written
    journal.assert_awaited_once_with("orders", [{"id": 7}], force_update=True,
                                     skip_products=False)
    write.assert_awaited_once_with([{"id": 7}], force_update=True, skip_products=False)


def test_an_empty_batch_is_pythons_without_asking():
    handed = AsyncMock(return_value=ANSWER)
    write = AsyncMock(return_value=(UpsertResult(0, [], 0, 0), 0))
    with patch.object(k2_executor, "hand_over", new=handed), \
            patch.object(k2_journal, "record", new=AsyncMock()), \
            patch.object(pg_orders_write, "upsert_orders_with_expenses", new=write):
        _land([])
    handed.assert_not_awaited()
    write.assert_awaited_once()


def test_the_order_step_keeps_what_it_reads_from_the_workers_answer():
    """`_upsert_orders_with_expenses`, which every order step calls: its
    return, the ids written and the three attributes the steps read after
    it. Kills: a step that reads the worker's write otherwise than Python's."""
    from core.sync_service import SyncService

    answer = {**ANSWER, "failed": 2, "unparseable": 1, "refused_orders": [[9, "source_id is NULL"]]}
    service = SyncService(store=None)  # type: ignore[arg-type]
    changed: List[int] = []
    with patch.object(k2_executor, "hand_over", new=AsyncMock(return_value=answer)):
        counted = asyncio.run(service._upsert_orders_with_expenses(
            [{"id": 7}], changed_ids_out=changed))
    assert counted == (3, 6)
    assert changed == [7, 5]
    assert (service._last_refused, service._last_refused_ids, service._last_unparseable) == (
        2, ((9, "source_id is NULL"),), 1)


def test_the_worker_holding_a_batch_fails_the_step():
    """Kills: a claimed batch never answered swallowed, and Python writing
    it beside the worker."""
    write = AsyncMock()
    with patch.object(k2_executor, "hand_over",
                      new=AsyncMock(side_effect=k2_executor.WorkerHoldsBatch("held"))), \
            patch.object(pg_orders_write, "upsert_orders_with_expenses", new=write):
        with pytest.raises(k2_executor.WorkerHoldsBatch):
            _land([{"id": 7}])
    write.assert_not_awaited()


def test_orders_are_written_live_once_switched():
    assert "orders" in k2_executor.LIVE_LANDINGS
