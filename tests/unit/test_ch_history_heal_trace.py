"""The archive's heal, durably (`core.ch_history.HEAL_ROW`).

A heal — the hourly ids-diff re-shipping versions below the copy's own
high-water mark — is the Rust worker's to make and to stamp, in a row of
`meta.mirror_state` (К1's harness holds the stamp). The daily comparison takes
that row into this process's memory, which the finding and the alerts' machine
note read.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock

import pytest

from core import ch_history

NOW = datetime.now(timezone.utc)


class _Conn:
    """Postgres as `reconcile_ch_history` asks it."""

    def __init__(self, pg_ids: List[int], heal: Optional[Dict[str, Any]] = None):
        self.pg_ids, self.heal = pg_ids, heal

    async def fetch(self, sql, *args):
        assert "id / 10000" in sql, sql
        out: Dict[int, int] = {}
        for i in self.pg_ids:
            if i <= args[0]:
                out[i // 10000] = out.get(i // 10000, 0) + 1
        return list(out.items())

    async def fetchrow(self, sql, arg):
        if arg == ch_history.HEAL_ROW:
            return self.heal
        if "order_versions" in sql:
            return {"n": 0, "oldest": None}
        return {"last_ok_at": NOW, "failures_since_ok": 0}


class _Pool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        conn = self.conn

        class Acq:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *a):
                return False
        return Acq()


@pytest.fixture
def archive(monkeypatch):
    """ClickHouse holding the ids 1 to 10 and Postgres the same, no heal known
    to this process, and `heal` the durable row a test gives."""
    async def execute(sql):
        assert "intDiv(id, 10000)" in sql, sql
        return "0\t10\n"

    monkeypatch.setattr(ch_history, "configured", lambda: True)
    monkeypatch.setattr(ch_history, "_execute", execute)
    monkeypatch.setattr(ch_history, "last_heal", {})
    monkeypatch.setattr(ch_history, "_ch_max_id", AsyncMock(return_value=10))

    def with_heal(row):
        monkeypatch.setattr("core.pg.get_pool", AsyncMock(
            return_value=_Pool(_Conn(list(range(1, 11)), heal=row))))
    return with_heal


@pytest.mark.asyncio
async def test_the_daily_comparison_sees_a_heal_the_worker_made(archive):
    """The durable row says the worker re-shipped 39 versions an hour ago. The
    comparison reports it, and the alerts' note can say so."""
    from core.data_quality import machine_attempts_note

    heal = {"last_ok_at": NOW - timedelta(hours=1), "last_rows": 39}
    archive(heal)

    issues = await ch_history.reconcile_ch_history()
    [found] = [i for i in issues if i.check_name == "ch_history_selfhealed"]
    assert found.count == 39
    assert ch_history.last_heal == {"at": heal["last_ok_at"], "shipped": 39}
    note = machine_attempts_note(now=NOW)
    assert note is not None and "auto re-shipped 39 rows" in note


@pytest.mark.asyncio
async def test_a_heal_older_than_a_day_is_not_news(archive):
    archive({"last_ok_at": NOW - timedelta(hours=30), "last_rows": 5})

    issues = await ch_history.reconcile_ch_history()
    assert not [i for i in issues if i.check_name == "ch_history_selfhealed"]


def test_an_older_row_never_overwrites_what_this_process_knows(monkeypatch):
    mine = {"at": NOW, "shipped": 7}
    monkeypatch.setattr(ch_history, "last_heal", dict(mine))
    ch_history._refresh_heal({"last_ok_at": NOW - timedelta(minutes=5), "last_rows": 99})
    assert ch_history.last_heal == mine
    ch_history._refresh_heal({"last_ok_at": NOW + timedelta(minutes=5), "last_rows": 3})
    assert ch_history.last_heal == {"at": NOW + timedelta(minutes=5), "shipped": 3}


def test_no_row_and_a_row_never_stamped_change_nothing(monkeypatch):
    monkeypatch.setattr(ch_history, "last_heal", {})
    ch_history._refresh_heal(None)
    ch_history._refresh_heal({"last_ok_at": None, "last_rows": None})
    assert ch_history.last_heal == {}


def test_the_row_is_the_archives_own():
    assert ch_history.HEAL_ROW == "clickhouse.order_versions.heal"
    assert ch_history.HEAL_ROW.startswith(ch_history.STATE_ROW)
