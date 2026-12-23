"""Chains 3, 6 and 6a send the statements they sent before step 14 — byte for byte.

Rule 12 of the step-14 plan: a Postgres writer's body moves unchanged, with no
clean-up of its SQL on the way. S14-09 deleted the routing round chain 3's,
chain 6's and chain 6a's writers — the flag, the preconditions, the hold, the
preflight and DuckDB's own order writers — and left the writers themselves
alone: `decide()`, the refusals, the latch and its owner rows (decision 3),
`writes:<table>` and the mirror's `WATERMARK_OK_SQL`.

This proves it. Each writer is driven through a connection that records every
call, in order — the statement's text, how many arguments or rows went with
it, every transaction it opened — and the record is held to a literal taken
on the commit before S14-09 (`d544144c`), which equals the same recording on
the plan's reference commit `57fd7c22` under production's `KS_PG_DERIVE=own`
(`tests/integration/golden/chain_writers_sql.json`). A changed statement, an
added or dropped one, a transaction more or less, a latch or owner claim
moved: each fails here, and the answer is never an edited literal.

Driven, not read: the writers render some statements from the shared parse's
column lists (`core.landing_rows`) and from `pg_landing`'s templates, so a
change upstream of the writer's own text shows here too.

Re-recorded once, under the owner's decision O1 (a) (2026-11-11: a fix of a
reproduced defect may change a pinned literal in the same PR, which lists every
changed statement): chain 3's four `orders_*` scenarios for A5, the expenses
that follow KeyCRM (O2 (a)) — the stored expenses read before the latch and
under lock — and `orders_expense_dropped` added, which pins the deletion. Every
other scenario is the literal of `d544144c`, unchanged.

Re-recorded a second time, under the owner's approval of the analysts'
warehouse (design revision 3.1, phase 1, 2026-11-13): `orders_expense_dropped`
only, whose deletion now returns `expense_type_id` too — the one statement that
moved. The captures of revision 0036 that ride on chains 3 and 6 (the expense
deletions inside chain 3's transaction, the catalogue's versions after chain
6's) are recorded switched off here (`KS_ANALYTICS_CAPTURES=off`): this pins the
chains' own statements.

Re-recorded a third time, for revision 0038 (2026-11-16: the discount on orders
and their lines, landed beside the order). Three statement texts moved and
nothing else: `pg_landing._ORDER_UPSERT` and `_ORDER_PRODUCT_INSERT` name the
eleven discount columns, and `restore_manager_comments`' locked read selects
them with the rest of `landing_rows.ORDER_COLUMNS`. The recording was held to
the previous literal with exactly those three texts substituted before it was
written — the same calls, counts, arguments and transactions.

Cut down at К2 step 5c (2026-12): the scenarios of the orders', the catalogue's
and the expense types' landing writes went with Python's writers. The Rust
worker's statements are held by `rust/contract/`.
"""
from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest
from tests.helpers.chain_writers_sql import GOLDEN, _Recorder

T0 = datetime(2026, 9, 20, 10, 0, tzinfo=timezone.utc)


class _Pool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self, timeout=None):
        conn = self.conn

        @asynccontextmanager
        async def held():
            yield conn

        return held()


async def _record(writer, rows=None):
    recorder = _Recorder(rows)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=_Pool(recorder))), \
            patch("core.pg.require_revision", new=AsyncMock()), \
            patch.dict(os.environ, {"KS_ANALYTICS_CAPTURES": "off"}):
        await writer()
    return recorder.calls


def _scenarios():
    from core import pg_orders_write
    from core.landing_rows import ORDER_COLUMNS

    stored = {c: None for c in ORDER_COLUMNS}
    stored.update(id=1, source_id=1, status_id=12, grand_total=100)
    return {
        "misses": (lambda: pg_orders_write.record_backfill_misses(
            {5: "gone", 6: "empty"}), None),
        "comments": (lambda: pg_orders_write.restore_manager_comments(
            {1: "utm_source=x"}), None),
        "comments_held": (lambda: pg_orders_write.restore_manager_comments(
            {1: "utm_source=x"}),
            lambda sql: [stored] if "manager_comment IS NULL" in sql else []),
    }


def _golden():
    return json.loads(GOLDEN.read_text(encoding="utf-8"))


def test_every_scenario_the_literal_holds_is_driven():
    """Kills: a scenario dropped from the test while its literal stays, or
    the other way round — either would read as covered and be unchecked."""
    assert set(_scenarios()) == set(_golden()["scenarios"])


def test_the_shared_stamp_is_the_literal():
    """`WATERMARK_OK_SQL` is the stamp every derived layer writes, and the
    Rust worker its own copy of. Kills: an edit of it, even one no driven
    scenario reaches."""
    from core.pg_landing import WATERMARK_OK_SQL

    assert WATERMARK_OK_SQL == _golden()["WATERMARK_OK_SQL"]


@pytest.mark.asyncio
async def test_the_record_is_not_vacuous():
    """The recording sees what a writer sends: a comment restored opens a
    transaction, claims and writes the header. Kills: a recorder that returned
    before the writer reached Postgres."""
    calls = await _record(*_scenarios()["comments_held"])
    sql = " ".join(c[1] for c in calls if len(c) > 2)
    assert ["begin"] in calls
    for statement in ("INSERT INTO meta.chain_watermarks", "INSERT INTO bronze.orders"):
        assert statement in sql, statement
