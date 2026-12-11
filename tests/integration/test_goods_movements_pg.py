"""The goods movements import against a real PostgreSQL (revision 0048).

The suite's database is at the head. The cabinet is
`tests/helpers/goods_movements_fakes.FakeCabinet`; everything else is the real
thing: the revision's tables, the job's writers, its owed query, its counts
and its stamp. The tables and the job's stamp are cleared around every test.

Each test names the mutation it kills.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import goods_movements as gm
from tests.helpers.goods_movements_fakes import MADE, FakeCabinet, movement, position, session, stock

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

SEEN = datetime(2026, 12, 11, 0, 50, tzinfo=timezone.utc)


async def _clear(conn) -> None:
    await conn.execute("DELETE FROM bronze.goods_movement_lines")
    await conn.execute("DELETE FROM bronze.goods_movements")
    await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1", gm.STATE_ROW)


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


def _receipt(movement_id: int = 7, n: int = 3, **over):
    lines = [position(movement_id * 1000 + i + 1, movement_id, offer_id=700 + i, quantity=5 + i,
                      price=100.25, purchased_price=98.5) for i in range(n)]
    return movement(movement_id, "receipt", lines=lines, **over), lines


async def _row(pool, movement_id: int):
    async with pool.acquire() as conn:
        return await conn.fetchrow("SELECT * FROM bronze.goods_movements WHERE id = $1",
                                   movement_id)


async def _lines(pool, movement_id: int):
    async with pool.acquire() as conn:
        return await conn.fetch("SELECT * FROM bronze.goods_movement_lines "
                                "WHERE movement_id = $1 ORDER BY id", movement_id)


class TestTheTables:
    @pytest.mark.asyncio
    async def test_the_columns_are_as_the_writers_write_them(self, pool):
        async with pool.acquire() as conn:
            cols = {}
            for table in ("goods_movements", "goods_movement_lines"):
                cols[table] = {
                    r["column_name"]: (r["data_type"], r["numeric_precision"], r["numeric_scale"],
                                       r["is_nullable"])
                    for r in await conn.fetch(
                        "SELECT column_name, data_type, numeric_precision, numeric_scale, "
                        "is_nullable FROM information_schema.columns "
                        "WHERE table_schema = 'bronze' AND table_name = $1", table)}
            comments = [await conn.fetchval(f"SELECT obj_description('bronze.{t}'::regclass)")
                        for t in ("goods_movements", "goods_movement_lines")]
        movements, lines = cols["goods_movements"], cols["goods_movement_lines"]
        assert set(movements) == set(gm._MOVEMENT_COLUMNS) | {
            "first_seen_at", "last_seen_at", "lines_fetched_at", "lines_error"}
        assert set(lines) == set(gm._LINE_COLUMNS) | {"fetched_at"}
        assert movements["created_at"][0] == "timestamp with time zone"
        assert lines["quantity"] == ("integer", 32, 0, "NO")
        assert lines["price"] == ("numeric", 14, 2, "YES")
        assert lines["purchased_price"] == ("numeric", 14, 2, "YES")
        assert all("core.goods_movements" in c for c in comments)

    @pytest.mark.asyncio
    async def test_the_readonly_role_reads_them_and_cannot_write_them(self, pool):
        async with pool.acquire() as conn:
            for table in ("bronze.goods_movements", "bronze.goods_movement_lines"):
                can = await conn.fetchrow(
                    f"SELECT has_table_privilege('ks_readonly', '{table}', 'SELECT') s, "
                    f"has_table_privilege('ks_readonly', '{table}', 'INSERT') i")
                assert can["s"] is True and can["i"] is False

    @pytest.mark.asyncio
    async def test_a_sale_is_refused_by_the_table(self, pool):
        """A sale's destination is the client. Kills: the CHECK dropped."""
        async with pool.acquire() as conn:
            with pytest.raises(asyncpg.CheckViolationError):
                await conn.execute(
                    "INSERT INTO bronze.goods_movements (id, event, created_at, positions, "
                    "payload) VALUES (1, 'sold', now(), 1, '{}')")


class TestTheWriters:
    @pytest.mark.asyncio
    async def test_a_page_is_upserted_as_served_and_owes_its_positions(self, pool):
        served, _ = _receipt(comment="Від постачальника")
        assert await gm.write_movements(pool, [gm.parse_movement(served, "receipt")], SEEN) == 1
        row = await _row(pool, 7)
        assert (row["event"], row["user_id"], row["destination_id"], row["positions"]) == (
            "receipt", 41, 1, 3)
        assert row["created_at"] == MADE and row["comment"] == "Від постачальника"
        assert row["first_seen_at"] == SEEN == row["last_seen_at"]
        assert row["lines_fetched_at"] is None and row["lines_error"] is None
        payload = json.loads(row["payload"])
        assert payload["id"] == 7 and not set(gm.EMBEDDED) & set(payload)

    @pytest.mark.asyncio
    async def test_positions_are_written_exactly_and_mark_their_movement_read(self, pool):
        served, lines = _receipt()
        await gm.write_movements(pool, [gm.parse_movement(served, "receipt")], SEEN)
        parsed = [gm.parse_line(x, 7) for x in lines]
        assert await gm.write_lines(pool, 7, parsed) == 3
        got = await _lines(pool, 7)
        assert [(r["id"], r["offer_id"], r["quantity"], r["in_fact"]) for r in got] == [
            (7001, 700, 5, 5), (7002, 701, 6, 6), (7003, 702, 7, 7)]
        assert got[0]["price"] == Decimal("100.25") and got[0]["purchased_price"] == Decimal("98.50")
        assert got[0]["created_at"] == MADE and got[0]["currency_code"] == "UAH"
        assert not set(gm.LINE_EMBEDDED) & set(json.loads(got[0]["payload"]))
        assert (await _row(pool, 7))["lines_fetched_at"] is not None

    @pytest.mark.asyncio
    async def test_an_unchanged_row_keeps_its_mark_and_a_changed_one_owes_again(self, pool):
        """Kills: every movement re-read every night, or an edited receipt
        never re-read."""
        served, lines = _receipt()
        await gm.write_movements(pool, [gm.parse_movement(served, "receipt")], SEEN)
        await gm.write_lines(pool, 7, [gm.parse_line(x, 7) for x in lines])
        later = SEEN + timedelta(days=1)
        await gm.write_movements(pool, [gm.parse_movement(served, "receipt")], later)
        row = await _row(pool, 7)
        assert row["lines_fetched_at"] is not None and row["last_seen_at"] == later
        assert row["first_seen_at"] == SEEN
        edited, _ = _receipt(n=4)
        await gm.write_movements(pool, [gm.parse_movement(edited, "receipt")], later)
        assert (await _row(pool, 7))["lines_fetched_at"] is None

    @pytest.mark.asyncio
    async def test_a_re_read_replaces_its_own_positions_and_no_other_movement_s(self, pool):
        """Kills: a removed position kept, or a re-read deleting across
        movements."""
        first, first_lines = _receipt(7)
        second, second_lines = _receipt(8)
        await gm.write_movements(pool, [gm.parse_movement(first, "receipt"),
                                        gm.parse_movement(second, "receipt")], SEEN)
        await gm.write_lines(pool, 7, [gm.parse_line(x, 7) for x in first_lines])
        await gm.write_lines(pool, 8, [gm.parse_line(x, 8) for x in second_lines])
        await gm.write_lines(pool, 7, [gm.parse_line(first_lines[0], 7)])
        assert [r["id"] for r in await _lines(pool, 7)] == [7001]
        assert len(await _lines(pool, 8)) == 3
        await gm.write_lines(pool, 7, [])
        assert not await _lines(pool, 7) and (await _row(pool, 7))["lines_fetched_at"] is not None

    @pytest.mark.asyncio
    async def test_a_refusal_leaves_the_positions_owed_and_a_read_clears_it(self, pool):
        served, lines = _receipt()
        await gm.write_movements(pool, [gm.parse_movement(served, "receipt")], SEEN)
        await gm.refuse_lines(pool, 7, "LinesShort: movement 7: 2 positions read of 3")
        row = await _row(pool, 7)
        assert row["lines_error"].startswith("LinesShort") and row["lines_fetched_at"] is None
        assert await gm.owed(pool, SEEN, gm.MAX_ID + 1, 10) == [(7, 3)]
        await gm.write_lines(pool, 7, [gm.parse_line(x, 7) for x in lines])
        assert (await _row(pool, 7))["lines_error"] is None

    @pytest.mark.asyncio
    async def test_owed_is_newest_first_below_the_cursor_and_listed_by_this_run(self, pool):
        """Kills: the oldest first, a cursor that repeats, or a movement
        KeyCRM stopped listing asked for every night."""
        served = [gm.parse_movement(_receipt(i)[0], "receipt") for i in (3, 5, 9)]
        await gm.write_movements(pool, served, SEEN)
        later = SEEN + timedelta(days=1)
        await gm.write_movements(pool, served[1:], later)
        assert await gm.owed(pool, SEEN, gm.MAX_ID + 1, 10) == [(9, 3), (5, 3), (3, 3)]
        assert await gm.owed(pool, later, gm.MAX_ID + 1, 10) == [(9, 3), (5, 3)]
        assert await gm.owed(pool, later, 9, 10) == [(5, 3)]
        assert await gm.owed(pool, SEEN, gm.MAX_ID + 1, 1) == [(9, 3)]

    @pytest.mark.asyncio
    async def test_an_id_served_twice_on_one_page_is_one_row(self, pool):
        """Kills: 'ON CONFLICT DO UPDATE command cannot affect row a second time'."""
        one = gm.parse_movement(_receipt()[0], "receipt")
        assert await gm.write_movements(pool, [one, one], SEEN) == 1


class TestTheRun:
    @pytest.mark.asyncio
    async def test_a_run_lands_the_movements_and_their_positions_and_stamps_it(self, pool):
        result = await gm.run_sync(session=session(FakeCabinet(stock())))
        assert "error" not in result, result.get("error")
        held = await gm.held_counts(pool, SEEN - timedelta(days=365))
        assert held["movements"] == {"edit": 60, "receipt": 2, "transfer": 1}
        assert held["lines"] == 126 and held["owed"] == 0 and held["refused"] == 0
        state = await gm.health_state(pool)
        assert state["failures_since_ok"] == 0 and state["rows"] == 63
        assert state["lines_owed"] == 0 and state["lines_refused"] == 0
        assert state["last_ok_age_s"] is not None and state["last_error_class"] is None

    @pytest.mark.asyncio
    async def test_a_night_cut_short_resumes_newest_first(self, pool):
        fake = FakeCabinet(stock())
        first = await gm.run_sync(session=session(fake), max_requests=23)
        assert "error" not in first and (await gm.health_state(pool))["lines_owed"] == 54
        async with pool.acquire() as conn:
            read = {r["id"] for r in await conn.fetch(
                "SELECT id FROM bronze.goods_movements WHERE lines_fetched_at IS NOT NULL")}
        assert read == set(range(55, 64))
        second = FakeCabinet(fake.store)
        assert "error" not in await gm.run_sync(session=session(second))
        assert second.asked_lines() == set(range(1, 55))
        assert (await gm.health_state(pool))["lines_owed"] == 0

    @pytest.mark.asyncio
    async def test_a_refused_movement_is_counted_and_stamped_with_its_class(self, pool):
        fake = FakeCabinet(stock())
        fake.store.lines[61] = fake.store.lines[61][:2]
        result = await gm.run_sync(session=session(fake))
        assert result["error"].startswith("MovementsIncomplete")
        state = await gm.health_state(pool)
        assert state["failures_since_ok"] == 1 and state["last_error_class"] == "MovementsIncomplete"
        assert state["lines_refused"] == 1 and state["lines_owed"] == 1

    @pytest.mark.asyncio
    async def test_a_failed_login_is_stamped_with_its_class(self, pool):
        await gm.run_sync(session=session(FakeCabinet(stock(), login_status=400)))
        state = await gm.health_state(pool)
        assert state["failures_since_ok"] == 1 and state["last_error_class"] == "CabinetAuthError"
        assert state["last_ok_age_s"] is None
