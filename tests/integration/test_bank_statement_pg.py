"""The bank statement import against a real PostgreSQL (revision 0046).

The suite's database is at the head. KeyCRM is
`tests/helpers/bank_statement_fakes.FakeKeyCRM`; everything else is the real
thing: the revision's table, the job's writer, its counts and its stamp. The
table and the job's stamp are cleared around every test.

Each test names the mutation it kills.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import bank_statement as bs
from tests.helpers.bank_statement_fakes import FakeKeyCRM, month_of_operations, operation

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

NOW = datetime(2024, 3, 20, 12, 0, tzinfo=timezone.utc)


async def _clear(conn) -> None:
    await conn.execute("DELETE FROM bronze.bank_transactions")
    await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", bs.STATE_ROW)


@pytest_asyncio.fixture
async def pool(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
    monkeypatch.setenv("KEYCRM_API_KEY", "test-key")
    created = await asyncpg.create_pool(DSN, min_size=1, max_size=3)
    async with created.acquire() as conn:
        await _clear(conn)
    try:
        with patch("core.pg.get_pool", new=AsyncMock(return_value=created)):
            yield created
    finally:
        async with created.acquire() as conn:
            await _clear(conn)
        await created.close()


async def _no_sleep(_seconds: float) -> None:
    return None


def _ops(*rows):
    return [bs.parse_row(r) for r in rows]


class TestTheTable:
    @pytest.mark.asyncio
    async def test_the_columns_are_as_the_revision_says(self, pool):
        async with pool.acquire() as conn:
            cols = {r["column_name"]: (r["data_type"], r["numeric_precision"], r["numeric_scale"],
                                       r["is_nullable"])
                    for r in await conn.fetch(
                        "SELECT column_name, data_type, numeric_precision, numeric_scale, is_nullable "
                        "FROM information_schema.columns "
                        "WHERE table_schema = 'bronze' AND table_name = 'bank_transactions'")}
            comment = await conn.fetchval(
                "SELECT obj_description('bronze.bank_transactions'::regclass)")
        assert cols["amount"] == ("numeric", 14, 2, "NO")
        assert cols["payments_data"][0] == "jsonb" and cols["created_at"][0] == "timestamp with time zone"
        assert set(cols) == set(bs._COLUMNS) | {"fetched_at"}
        assert "core.bank_statement" in comment

    @pytest.mark.asyncio
    async def test_the_readonly_role_reads_it(self, pool):
        """The descriptions name people, and `ks_readonly` reads `bronze`
        as it reads `bronze.buyers`. Kills: a table the read-only role
        cannot see, or one it could write."""
        async with pool.acquire() as conn:
            can = await conn.fetchrow(
                "SELECT has_table_privilege('ks_readonly', 'bronze.bank_transactions', 'SELECT') s, "
                "has_table_privilege('ks_readonly', 'bronze.bank_transactions', 'INSERT') i")
        assert can["s"] is True and can["i"] is False


class TestTheWriter:
    @pytest.mark.asyncio
    async def test_a_page_is_upserted_and_a_re_served_row_updated(self, pool):
        t = datetime(2024, 1, 10, 9, tzinfo=timezone.utc)
        assert await bs.write_page(pool, _ops(operation(1, t, amount=-12345.5),
                                               operation(2, t, amount=1500))) == 2
        assert await bs.write_page(pool, _ops(operation(1, t, amount=-12345.5,
                                                         description="уточнено", is_archived=True))) == 1
        async with pool.acquire() as conn:
            rows = await conn.fetch("SELECT id, amount, description, is_archived, "
                                    "payments_data->>'amount' AS pd FROM bronze.bank_transactions ORDER BY id")
        assert [(r["id"], r["amount"], r["description"], r["is_archived"]) for r in rows] == [
            (1, Decimal("-12345.50"), "уточнено", True),
            (2, Decimal("1500.00"), "Оплата за послуги згідно рахунку", False)]
        assert rows[0]["pd"] == "-12345.5"

    @pytest.mark.asyncio
    async def test_an_id_served_twice_on_one_page_is_one_row(self, pool):
        """KeyCRM's pages shift as operations arrive. Kills: 'ON CONFLICT
        DO UPDATE command cannot affect row a second time'."""
        t = datetime(2024, 1, 10, 9, tzinfo=timezone.utc)
        assert await bs.write_page(pool, _ops(operation(1, t), operation(1, t))) == 1

    @pytest.mark.asyncio
    async def test_a_prune_deletes_only_the_month_s_unlisted_rows(self, pool):
        """Kills: a prune that reaches another month, or deletes a listed
        row."""
        jan = month_of_operations(2024, 1, 3, 10)
        feb = month_of_operations(2024, 2, 2, 20)
        await bs.write_page(pool, _ops(*jan, *feb))
        first, after = bs.month_window(date(2024, 1, 1))
        await bs.write_page(pool, _ops(jan[0]), prune=(first, after, [10, 12]))
        async with pool.acquire() as conn:
            ids = [r["id"] for r in await conn.fetch(
                "SELECT id FROM bronze.bank_transactions ORDER BY id")]
        assert ids == [10, 12, 20, 21]

    @pytest.mark.asyncio
    async def test_the_counts_are_by_the_utc_month_keycrm_filters_by(self, pool):
        """23:30 UTC on 31 January is 1 February in Kyiv; KeyCRM's filter is
        UTC. Kills: a count taken in Kyiv, which would never add up."""
        await bs.write_page(pool, _ops(
            operation(1, datetime(2024, 1, 31, 23, 30, tzinfo=timezone.utc)),
            operation(2, datetime(2024, 2, 1, 0, 30, tzinfo=timezone.utc))))
        total, by_month = await bs.held_counts(pool)
        assert total == 2 and by_month == {date(2024, 1, 1): 1, date(2024, 2, 1): 1}


class TestTheRun:
    def _history(self):
        rows = (month_of_operations(2023, 12, 55, 1) + month_of_operations(2024, 1, 70, 100)
                + month_of_operations(2024, 3, 12, 300, day=2))
        return rows + [operation(400 + i, NOW - timedelta(days=1, minutes=i)) for i in range(4)]

    @pytest.mark.asyncio
    async def test_a_run_lands_the_history_and_stamps_it(self, pool):
        api = FakeKeyCRM(self._history())
        result = await bs.run_sync(api=api, now=NOW, sleep=_no_sleep)
        assert "error" not in result and result["held"] == 141
        again = await bs.run_sync(api=api, now=NOW, sleep=_no_sleep)
        assert again["complete"] is True and again["requests"] == 2
        state = await bs.health_state(pool)
        assert state["failures_since_ok"] == 0 and state["rows"] == 141
        assert state["last_ok_age_s"] is not None and state["last_error_class"] is None

    @pytest.mark.asyncio
    async def test_a_refused_row_is_a_stamped_failure_whose_class_is_published(self, pool):
        rows = self._history()
        rows[-1] = {**rows[-1], "amount": "n/a"}
        result = await bs.run_sync(api=FakeKeyCRM(rows), now=NOW, sleep=_no_sleep)
        assert result["error"].startswith("StatementRefused: bank operation 403: amount")
        state = await bs.health_state(pool)
        assert state["failures_since_ok"] == 1 and state["last_error_class"] == "StatementRefused"
        assert state["last_ok_age_s"] is None
