"""К2 step 4 for chain 4, without services: the buyers step's write handing
KeyCRM's answers to the Rust worker (`core.sync_service.land_buyers`), and
the worker's answer read back as the writer's own return
(`core.pg_buyers_write.result_of_live_answer`). The database's half — the
worker writing the batch live, its verdicts decided by the classifier's Rust
copy in the same transaction, every side effect compared with Python's — is
`tests/integration/test_rust_k2_live.py`. Each test names the mutation it
kills."""
from __future__ import annotations

import asyncio
import re
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core import k2_executor, k2_journal, pg_buyers_write
from core.pg_buyers_write import LIVE_ANSWER_KEYS, LiveAnswerUnreadable, result_of_live_answer

ROOT = Path(__file__).resolve().parents[2]
BUYERS_RS = ROOT / "rust" / "crates" / "ks-worker" / "src" / "landing" / "buyers.rs"
LIVE_RS = ROOT / "rust" / "crates" / "ks-worker" / "src" / "landing" / "buyers" / "live.rs"

ANSWER: Dict[str, Any] = {"buyers": 2, "skipped": [5.0, True, "7", None, 1700]}


def _rust_keys() -> List[str]:
    """The answer's keys as the worker names them: `ANSWER_KEY` in
    `buyers.rs` (whose `ERROR_KEY` is the shadow's), then every `*_KEY`
    constant of `buyers/live.rs`, in order."""
    count = re.search(r'pub const ANSWER_KEY: &str = "(\w+)";', BUYERS_RS.read_text())
    assert count, "buyers.rs lost ANSWER_KEY"
    rest = re.findall(r'pub const [A-Z_]+_KEY: &str = "(\w+)";', LIVE_RS.read_text())
    return [count.group(1), *rest]


def test_python_reads_every_key_the_worker_answers_and_no_other():
    """Kills: a key renamed on one side, which the step would then fail on
    every batch the worker wrote."""
    assert _rust_keys() == list(LIVE_ANSWER_KEYS)


def test_the_answer_never_carries_the_protocols_refusal():
    """Kills: the skipped buyers answered under `refused`, which the
    hand-over reads as a batch the worker left to Python — every batch would
    then be written twice, and counted as a fallback."""
    assert k2_executor.REFUSED not in LIVE_ANSWER_KEYS
    assert k2_executor.REFUSED not in _rust_keys()


def test_the_answer_is_the_writers_return_and_its_skipped_ids_as_given():
    """The ids are the payloads' own: `_refusal` skips a float, a boolean,
    text or a null as it finds it, and the step counts them."""
    assert result_of_live_answer(ANSWER) == (2, [5.0, True, "7", None, 1700])
    assert result_of_live_answer({"buyers": 0, "skipped": []}) == (0, [])


@pytest.mark.parametrize("answer", [
    {"buyers": 1},
    {"skipped": []},
    {"buyers": "1", "skipped": []},
    {"buyers": True, "skipped": []},
    {"buyers": -1, "skipped": []},
    {"buyers": 1, "skipped": "17"},
    {"buyers": 1, "skipped": None},
], ids=["no skipped", "no count", "a count that is text", "a count that is a boolean",
        "a negative count", "skipped ids that are text", "no skipped ids"])
def test_an_answer_this_build_does_not_read_fails_the_step(answer):
    """Kills: an answer read with a default, which would hand the step counts
    the worker never gave — `list("17")` is two skipped buyers."""
    with pytest.raises(LiveAnswerUnreadable):
        result_of_live_answer(answer)


def _land(answers, buyers, store) -> tuple:
    from core.sync_service import land_buyers

    skipped: List[Any] = ["earlier"]
    written = asyncio.run(land_buyers(store, answers, buyers, skipped_out=skipped))
    return written, skipped


def test_a_batch_the_worker_wrote_is_neither_journalled_nor_written_again():
    """Kills: a switched batch also journalled for the shadow, or written by
    Python after the worker; or the skipped ids lost, which would hide
    `BuyersRefused`."""
    handed = AsyncMock(return_value=ANSWER)
    journal = AsyncMock()
    store = MagicMock()
    store.upsert_buyers = AsyncMock()
    with patch.object(k2_executor, "hand_over", new=handed), \
            patch.object(k2_journal, "record", new=journal):
        written, skipped = _land([{"id": 7}], ["the step's reading"], store)
    handed.assert_awaited_once_with("buyers", [{"id": 7}])
    journal.assert_not_awaited()
    store.upsert_buyers.assert_not_awaited()
    assert written == 2
    assert skipped == ["earlier", 5.0, True, "7", None, 1700]


def test_a_batch_left_to_python_is_journalled_and_written_as_before():
    """Not switched, refused, or a worker that is down: KeyCRM's answers
    journalled for the shadow, and the step's reading written by the store.
    Kills: the shadow's journal skipped, or Python's write handed the answers
    rather than the buyers."""
    journal = AsyncMock()
    store = MagicMock()

    async def upsert(buyers, *, skipped_out=None):
        skipped_out.append(9)
        return 3

    store.upsert_buyers = upsert
    with patch.object(k2_executor, "hand_over", new=AsyncMock(return_value=None)), \
            patch.object(k2_journal, "record", new=journal):
        assert _land([{"id": 7}], ["the step's reading"], store) == (3, ["earlier", 9])
    journal.assert_awaited_once_with("buyers", [{"id": 7}])


def test_buyers_without_answers_are_pythons_without_asking():
    """Only a stand-in for KeyCRM hands the step buyers and no answers: an
    empty batch handed over would be answered 0 while Python writes them."""
    handed = AsyncMock(return_value=ANSWER)
    store = MagicMock()
    store.upsert_buyers = AsyncMock(return_value=1)
    with patch.object(k2_executor, "hand_over", new=handed), \
            patch.object(k2_journal, "record", new=AsyncMock()):
        assert _land([], ["the step's reading"], store)[0] == 1
    handed.assert_not_awaited()


def test_the_worker_holding_a_batch_fails_the_write():
    """Kills: a claimed batch never answered swallowed, and Python writing
    it beside the worker."""
    store = MagicMock()
    store.upsert_buyers = AsyncMock()
    with patch.object(k2_executor, "hand_over",
                      new=AsyncMock(side_effect=k2_executor.WorkerHoldsBatch("held"))):
        with pytest.raises(k2_executor.WorkerHoldsBatch):
            _land([{"id": 7}], ["the step's reading"], store)
    store.upsert_buyers.assert_not_awaited()


class _Buyer:
    def __init__(self, bid):
        self.id, self.birthday = bid, None


def _step(answer, monkeypatch):
    """The real buyers step, KeyCRM answering two buyers and the worker
    `answer`ing the hand-over."""
    from core import sync_service as mod
    from core.sync_service import SyncService

    async def fetch(ids, *, errors_out=None, raw_out=None):
        raw_out.extend({"id": bid} for bid in ids)
        return [_Buyer(bid) for bid in ids]

    client = MagicMock()
    client.fetch_buyers_by_ids = fetch
    monkeypatch.setattr(mod, "get_async_client", AsyncMock(return_value=client))
    monkeypatch.setattr(k2_executor, "hand_over", AsyncMock(return_value=answer))
    store = MagicMock()
    store.get_missing_buyer_ids = AsyncMock(return_value=[2, 1])
    store.set_last_sync_time = AsyncMock()
    store.upsert_buyers = AsyncMock(side_effect=AssertionError("Python wrote a switched batch"))
    svc = SyncService(store=store)
    written = asyncio.run(svc.sync_missing_buyers())
    return written, svc, store


def test_the_step_reads_the_workers_answer_as_its_own(monkeypatch):
    """The step's record, its watermark and its count, whoever wrote.
    Kills: a step that counts the worker's skipped buyers otherwise."""
    written, svc, store = _step({"buyers": 1, "skipped": [2]}, monkeypatch)
    assert written == 1
    block = svc.buyer_sync_state.published(retry_in_s=None)
    assert (block["last_written"], block["last_skipped_bad"], block["last_selected"]) == (1, 1, 2)
    store.set_last_sync_time.assert_awaited_once_with("buyers")
    k2_executor.hand_over.assert_awaited_once_with("buyers", [{"id": 1}, {"id": 2}])


def test_every_buyer_the_worker_skipped_is_buyers_refused(monkeypatch):
    """Kills: a worker's "0 written, 2 skipped" read as a quiet success —
    the watermark stamped over buyers Postgres refused."""
    written, svc, store = _step({"buyers": 0, "skipped": [1, 2]}, monkeypatch)
    assert written == 0
    assert svc.buyer_sync_state.last_error_class == "BuyersRefused"
    store.set_last_sync_time.assert_not_awaited()


def test_an_answer_the_step_cannot_read_fails_the_step(monkeypatch):
    written, svc, store = _step({"buyers": "one"}, monkeypatch)
    assert written == 0
    assert svc.buyer_sync_state.last_error_class == "LiveAnswerUnreadable"
    store.set_last_sync_time.assert_not_awaited()


def test_buyers_are_written_live_once_switched():
    assert "buyers" in k2_executor.LIVE_LANDINGS
    assert pg_buyers_write.LIVE_ANSWER_KEYS == ("buyers", "skipped")
