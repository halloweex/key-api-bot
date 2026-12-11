"""The finance journal import against a real PostgreSQL (revision 0047).

The suite's database is at the head. The cabinet is
`tests/helpers/finance_journal_fakes.FakeCabinet`; everything else is the real
thing: the revision's table, the job's writer and prune, its counts and its
stamp. The table and the job's stamp are cleared around every test.

Each test names the mutation it kills.
"""
from __future__ import annotations

import json
import os
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import finance_journal as fj
from tests.helpers.finance_journal_fakes import PAID, FakeCabinet, entry, journal, session

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")


async def _clear(conn) -> None:
    await conn.execute("DELETE FROM bronze.finance_payments")
    await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", fj.STATE_ROW)


@pytest_asyncio.fixture
async def pool(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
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


def _parsed(*rows, kind="global"):
    return [fj.parse_row(r, kind) for r in rows]


class TestTheTable:
    @pytest.mark.asyncio
    async def test_the_columns_are_as_the_writer_writes_them(self, pool):
        async with pool.acquire() as conn:
            cols = {r["column_name"]: (r["data_type"], r["numeric_precision"], r["numeric_scale"],
                                       r["is_nullable"])
                    for r in await conn.fetch(
                        "SELECT column_name, data_type, numeric_precision, numeric_scale, is_nullable "
                        "FROM information_schema.columns "
                        "WHERE table_schema = 'bronze' AND table_name = 'finance_payments'")}
            comment = await conn.fetchval(
                "SELECT obj_description('bronze.finance_payments'::regclass)")
        assert cols["amount"] == ("numeric", 14, 2, "NO")
        assert cols["payload"][0] == "jsonb" and cols["payment_date"][0] == "timestamp with time zone"
        assert set(cols) == set(fj._COLUMNS) | {"fetched_at"}
        assert "core.finance_journal" in comment

    @pytest.mark.asyncio
    async def test_the_readonly_role_reads_it_and_cannot_write_it(self, pool):
        async with pool.acquire() as conn:
            can = await conn.fetchrow(
                "SELECT has_table_privilege('ks_readonly', 'bronze.finance_payments', 'SELECT') s, "
                "has_table_privilege('ks_readonly', 'bronze.finance_payments', 'INSERT') i")
        assert can["s"] is True and can["i"] is False

    @pytest.mark.asyncio
    async def test_a_kind_the_job_does_not_read_is_refused(self, pool):
        """The order payments embed the client. Kills: the CHECK dropped."""
        async with pool.acquire() as conn:
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(
                    "INSERT INTO bronze.finance_payments (id, kind, is_expense, amount, "
                    "source_currency, status, payment_date, created_at, payload) "
                    "VALUES (1, 'payments', false, 1, 'UAH', 'paid', now(), now(), '{}')")


class TestTheWriter:
    @pytest.mark.asyncio
    async def test_a_page_is_upserted_exactly_and_an_edit_rewrites_it(self, pool):
        assert await fj.write_page(pool, _parsed(entry(7, amount="1250.55"),
                                                 entry(8, amount=0.1))) == 2
        assert await fj.write_page(pool, _parsed(entry(7, amount="1250.55", status="canceled"))) == 1
        async with pool.acquire() as conn:
            rows = await conn.fetch("SELECT id, kind, amount, status, user_id, payment_date, "
                                    "payload FROM bronze.finance_payments ORDER BY id")
        assert [(r["id"], r["kind"], r["amount"], r["status"], r["user_id"]) for r in rows] == [
            (7, "global", Decimal("1250.55"), "canceled", 41),
            (8, "global", Decimal("0.10"), "paid", 41)]
        assert rows[0]["payment_date"] == PAID
        payload = json.loads(rows[0]["payload"])
        assert payload["id"] == 7 and not set(fj.EMBEDDED) & set(payload)

    @pytest.mark.asyncio
    async def test_an_id_served_twice_on_one_page_is_one_row(self, pool):
        """Pages shift as entries arrive. Kills: 'ON CONFLICT DO UPDATE
        command cannot affect row a second time'."""
        assert await fj.write_page(pool, _parsed(entry(7), entry(7))) == 1

    @pytest.mark.asyncio
    async def test_prune_deletes_within_the_kind_and_only_what_was_not_listed(self, pool):
        await fj.write_page(pool, _parsed(entry(1), entry(2)))
        await fj.write_page(pool, _parsed(entry(3, "source"), kind="source"))
        assert await fj.prune(pool, "global", [1]) == 1
        assert await fj.held_counts(pool) == {"global": 1, "source": 1}

    @pytest.mark.asyncio
    async def test_a_prune_past_its_ceiling_deletes_nothing(self, pool):
        """Kills: the check made after the commit, or outside the transaction."""
        await fj.write_page(pool, _parsed(entry(1), entry(2), entry(3)))
        with pytest.raises(fj.JournalShrank, match="global: 2 entries"):
            await fj.prune(pool, "global", [1], limit=1)
        assert await fj.held_counts(pool) == {"global": 3}

    @pytest.mark.asyncio
    async def test_an_empty_listing_deletes_nothing(self, pool):
        await fj.write_page(pool, _parsed(entry(1), entry(2)))
        assert await fj.prune(pool, "global", []) == 0
        assert await fj.held_counts(pool) == {"global": 2}


class TestTheRun:
    @pytest.mark.asyncio
    async def test_a_run_lands_the_journal_and_stamps_it(self, pool):
        result = await fj.run_sync(session=session(FakeCabinet(journal())))
        assert "error" not in result
        assert await fj.held_counts(pool) == {"global": 120, "source": 2, "balance_adjustment": 1}
        state = await fj.health_state(pool)
        assert state["failures_since_ok"] == 0 and state["rows"] == 123
        assert state["last_ok_age_s"] is not None and state["last_error_class"] is None

    @pytest.mark.asyncio
    async def test_a_second_run_forgets_a_deleted_entry(self, pool):
        rows = journal()
        fake = FakeCabinet(rows)
        await fj.run_sync(session=session(fake))
        rows["global"].pop(10)
        result = await fj.run_sync(session=session(fake))
        assert result["kinds"]["global"]["pruned"] == 1
        assert (await fj.held_counts(pool))["global"] == 119

    @pytest.mark.asyncio
    async def test_a_failed_run_is_stamped_with_its_class(self, pool):
        await fj.run_sync(session=session(FakeCabinet(journal(), login_status=400)))
        state = await fj.health_state(pool)
        assert state["failures_since_ok"] == 1 and state["last_error_class"] == "CabinetAuthError"
        assert state["last_ok_age_s"] is None

    @pytest.mark.asyncio
    async def test_a_back_dated_entry_is_read_like_any_other(self, pool):
        """The job reads every page, so an entry dated a year back lands.
        Kills: a reader stopping at the first page it already holds."""
        rows = journal()
        fake = FakeCabinet(rows)
        await fj.run_sync(session=session(fake))
        rows["global"].append(entry(8888, paid=PAID - timedelta(days=400)))
        await fj.run_sync(session=session(fake))
        assert (await fj.held_counts(pool))["global"] == 121
