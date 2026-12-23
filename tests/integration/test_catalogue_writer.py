"""Chain 6, the catalogue, as the standing watch reads it on a real Postgres.

The Rust worker writes `bronze.products` and `bronze.categories`, the whole
catalogue each time. Every write leaves what `core.pg_chain_invariants` judges
the two tables by, in one transaction and at one instant: each row's
`mirrored_at`, the table's watermark, and the chain's record of the instants
it has written at (`core.catalogue_record`). Here `_full_write` leaves that
state by the worker's own statements, defects are planted on it by hand, and
the watch reads it back:

- a product the next write does not carry is retired, an INFO that names it,
  and stays so however many writes pass;
- a served row that is gone, an emptied table and a row written round the
  chain are CRITICAL, each under its own name — the last for as long as the
  row keeps its instant, not until the next full write;
- one write that came short is told from retirements that piled up;
- a record nobody can parse blinds the watch, and it says so;
- the chain's two watermarks live in `meta.chain_watermarks`.

What the worker writes is proven by `tests/integration/test_rust_k2_live.py`.

The catalogue tables are emptied around each test, with the owner rows and the
two watermark rows.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import catalogue_record, chain_latch
from core import pg_chain_invariants as inv
from core.write_chains import CATALOGUE

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

PRODUCTS, CATEGORIES = CATALOGUE.CHAIN_TABLES

# What the worker is held to, statement by statement.
CONTRACTS = {
    table: json.loads((Path(__file__).resolve().parents[2] / "rust" / "contract" / name)
                      .read_text(encoding="utf-8"))
    for table, name in ((PRODUCTS, "products.json"), (CATEGORIES, "categories.json"))}


def _product(pid, name=None):
    """A row in the contract's column order."""
    return (pid, name or f"Product {pid}", 10, f"Brand {pid % 3}", f"S-{pid}", 100)


SERVED = [_product(1), _product(2), _product(3)]
CATS = [(10, "Care", None)]


async def _full_write(pool, rows, table=PRODUCTS):
    """One full write of `table` as the worker leaves it, in its one
    transaction: the rows and the watermark by the contract's statements, the
    record by the two functions the worker reaches it through (revision
    0044)."""
    contract = CONTRACTS[table]
    stamp = chain_latch.latch(CATALOGUE.CHAIN, CATALOGUE.WRITE_ENV)
    async with pool.acquire() as conn, conn.transaction():
        await chain_latch.claim(conn, CATALOGUE.CHAIN_TABLES, stamp)
        record = catalogue_record.parse_record(await conn.fetchval(
            "SELECT meta.k2_catalogue_record_open($1)", table))
        before = await conn.fetchval(
            "SELECT last_ok_at FROM meta.mirror_state WHERE table_name = $1", table)
        await conn.executemany(contract["upsert_sql"], rows)
        await conn.execute(contract["watermark_sql"], table, len(rows))
        await conn.execute("SELECT meta.k2_catalogue_record_close($1, $2, $3)",
                           table, sorted(record.stamps), before)


async def _clean(pool):
    async with pool.acquire() as conn:
        for table in CATALOGUE.CHAIN_TABLES:
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
                           list(CATALOGUE.CHAIN_TABLES))
        await conn.execute(
            "DELETE FROM meta.chain_watermarks WHERE key LIKE 'owner:%' "
            "OR key LIKE $2 OR key = ANY($1::text[])", list(CATALOGUE.CHAIN_SYNC_KEYS),
            catalogue_record.RECORD_PREFIX + "%")


@pytest_asyncio.fixture
async def pool(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", DSN)
    live = await asyncpg.create_pool(DSN, min_size=1, max_size=4)
    await _clean(live)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=live)), \
         patch("core.pg.require_revision", new=AsyncMock()):
        yield live
    await _clean(live)
    await live.close()


async def _pg(pool, sql, *params):
    async with pool.acquire() as conn:
        return await conn.fetch(sql, *params)


async def _last_ok_at(pool, table=PRODUCTS):
    (row,) = await _pg(pool, "SELECT last_ok_at FROM meta.mirror_state "
                             "WHERE table_name = $1", table)
    return row["last_ok_at"]


async def _facts(pool):
    """The standing watch's facts for this chain alone: every chain is
    watched, and the others' empty tables would be findings here."""
    every = inv.watched_chains()
    with patch.object(inv, "watched_chains", lambda: {
            name: at for name, at in every.items() if name == CATALOGUE.CHAIN}):
        return await inv.read_facts(pool=pool)


def _names(issues):
    return {(i.check_name, i.table_name, i.severity.value) for i in issues}


class TestTheWatermarks:
    @pytest.mark.asyncio
    async def test_the_watermarks_move_with_the_chain(self, pool):
        from core.store import AnalyticsStore

        store = AnalyticsStore()
        stamp = datetime(2026, 9, 30, 9, 0, tzinfo=timezone.utc)
        await store.set_last_sync_time("products", stamp)
        await store.set_last_sync_time("categories", stamp)

        assert await store.get_last_sync_time("products") == stamp
        keys = {r["key"] for r in await _pg(pool, "SELECT key FROM meta.chain_watermarks")}
        assert set(CATALOGUE.CHAIN_SYNC_KEYS) <= keys


class TestPlantedDefectsReachTheWatch:
    @pytest_asyncio.fixture
    async def written(self, pool):
        await _full_write(pool, SERVED)
        await _full_write(pool, CATS, CATEGORIES)
        assert inv.check_chain_invariants(await _facts(pool)) == []
        return pool

    @pytest.mark.asyncio
    async def test_a_product_the_next_write_leaves_out_is_retired(self, written):
        """Not a defect: KeyCRM stopped serving it, and the writer never
        deletes. The boundary is the last full write's own instant."""
        await _full_write(written, SERVED[:2] + [_product(4)])
        issues = inv.check_chain_invariants(await _facts(written))
        assert _names(issues) == {(inv.CATALOGUE_RETIRED, PRODUCTS, "INFO")}
        (retired,) = issues
        assert retired.sample_ids == (3,)

    @pytest.mark.asyncio
    async def test_a_deleted_served_row_is_lost(self, written):
        async with written.acquire() as conn:
            await conn.execute("DELETE FROM bronze.products WHERE id = 2")
        issues = inv.check_chain_invariants(await _facts(written))
        assert _names(issues) == {(inv.CATALOGUE_ROWS_LOST, PRODUCTS, "CRITICAL")}

    @pytest.mark.asyncio
    async def test_a_row_written_round_the_chain_is_named(self, written):
        async with written.acquire() as conn:
            await conn.execute("UPDATE bronze.products SET name = 'edited', "
                               "mirrored_at = now() + interval '1 second' WHERE id = 3")
        issues = inv.check_chain_invariants(await _facts(written))
        assert _names(issues) == {(inv.CATALOGUE_WRITTEN_AROUND, PRODUCTS, "CRITICAL")}
        (issue,) = issues
        assert issue.sample_ids == (3,)

    @pytest.mark.asyncio
    async def test_an_emptied_table_is_critical(self, written):
        async with written.acquire() as conn:
            await conn.execute("TRUNCATE bronze.categories")
        issues = inv.check_chain_invariants(await _facts(written))
        assert _names(issues) == {(inv.CATALOGUE_EMPTY, CATEGORIES, "CRITICAL")}

    @pytest.mark.asyncio
    async def test_a_host_clock_ahead_of_postgres_still_judges_lost(self, pool, monkeypatch):
        """"Lost" waits for the chain's own full write: `last_ok_at` at or
        after the handover. Both are read off Postgres's clock. Mutation:
        compare `last_ok_at` with the local marker's stamp — the web host's
        clock, taken just before the latching transaction begins — and a host
        a few ms ahead of Postgres reads the latching write as older than the
        handover, so a deleted row goes unjudged (it did, on a laptop's Docker
        VM: one suite run in two, the latching write was ~1 ms after the
        marker). Five seconds here, so the outcome does not hang on this
        machine's skew."""
        class Ahead(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + timedelta(seconds=5)

        monkeypatch.setattr(chain_latch, "datetime", Ahead)
        await _full_write(pool, SERVED)
        await _full_write(pool, CATS, CATEGORIES)
        assert await _last_ok_at(pool) < datetime.fromisoformat(
            chain_latch.latched_at(CATALOGUE.CHAIN)), "the marker is not ahead"
        assert inv.check_chain_invariants(await _facts(pool)) == []
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM bronze.products WHERE id = 2")
        issues = inv.check_chain_invariants(await _facts(pool))
        assert _names(issues) == {(inv.CATALOGUE_ROWS_LOST, PRODUCTS, "CRITICAL")}


class TestTheRecordOfTheChainsWrites:
    """The review's finding: "later than `last_ok_at`" lasted one full write.
    The record of the chain's own instants is what outlives it."""

    @pytest.mark.asyncio
    async def test_a_write_round_the_chain_outlives_the_next_full_write(self, pool):
        """The review's reproduction: a stray insert of an id KeyCRM never
        served and a retired product edited with its `mirrored_at` moved. Both
        used to read as retired one write later."""
        await _full_write(pool, CATS, CATEGORIES)
        await _full_write(pool, SERVED)
        await _full_write(pool, SERVED[:2])                  # 3 retired by the chain
        async with pool.acquire() as conn:
            await conn.execute("INSERT INTO bronze.products (id, name, brand, sku, price) "
                               "VALUES (777, 'stray insert', 'X', 'STRAY', 1.00)")
            await conn.execute("UPDATE bronze.products SET name = 'tampered retired', "
                               "price = 0.01, mirrored_at = now() WHERE id = 3")
        before = inv.check_chain_invariants(await _facts(pool))
        assert _names(before) == {(inv.CATALOGUE_WRITTEN_AROUND, PRODUCTS, "CRITICAL")}

        await _full_write(pool, SERVED[:2])                  # the next hourly write

        issues = inv.check_chain_invariants(await _facts(pool))
        assert _names(issues) == {(inv.CATALOGUE_WRITTEN_AROUND, PRODUCTS, "CRITICAL")}, (
            "the next full write turned a write round the chain into 'retired'")
        (around,) = issues
        assert around.sample_ids == (3, 777) and around.count == 2
        assert "recorded" in around.description

        # KeyCRM serving the row again is what clears it: the chain re-stamps it.
        await _full_write(pool, SERVED)
        (around,) = inv.check_chain_invariants(await _facts(pool))
        assert around.sample_ids == (777,)

    @pytest.mark.asyncio
    async def test_a_row_the_chain_retired_is_still_retired(self, pool):
        """The other half: the record must not turn the chain's own old
        instants into writes round it."""
        await _full_write(pool, CATS, CATEGORIES)
        await _full_write(pool, SERVED)
        await _full_write(pool, SERVED[:2])
        await _full_write(pool, SERVED[:1])
        issues = inv.check_chain_invariants(await _facts(pool))
        assert _names(issues) == {(inv.CATALOGUE_RETIRED, PRODUCTS, "INFO")}
        assert issues[0].sample_ids == (2, 3)

    @pytest.mark.asyncio
    async def test_a_short_write_is_one_write_against_the_one_before(self, pool):
        """The review's second finding on a real Postgres: 20 complete writes,
        each one product smaller, retire 10% of the table and are not a short
        write; one truncated write is, and the next complete one clears it."""
        await _full_write(pool, CATS, CATEGORIES)
        served = list(range(1, 201))
        await _full_write(pool, [_product(i) for i in served])
        for retired in range(1, 21):
            served.remove(retired)                           # KeyCRM retires one
            await _full_write(pool, [_product(i) for i in served])
        issues = inv.check_chain_invariants(await _facts(pool))
        assert _names(issues) == {(inv.CATALOGUE_RETIRED, PRODUCTS, "INFO")}
        assert issues[0].count == 20

        await _full_write(pool, [_product(i) for i in served[:150]])       # truncated
        issues = inv.check_chain_invariants(await _facts(pool))
        (short,) = [i for i in issues if i.check_name == inv.CATALOGUE_SHORT_WRITE]
        assert (short.severity.value, short.count) == ("WARN", 30)
        assert short.sample_ids == tuple(served[150:160])

        await _full_write(pool, [_product(i) for i in served])             # complete
        issues = inv.check_chain_invariants(await _facts(pool))
        assert _names(issues) == {(inv.CATALOGUE_RETIRED, PRODUCTS, "INFO")}

    @pytest.mark.asyncio
    async def test_a_record_nobody_can_parse_blinds_the_watch(self, pool):
        """It may not guess which instants were the chain's: the group reads
        as unwatched, which holds every condition as it was."""
        await _full_write(pool, CATS, CATEGORIES)
        await _full_write(pool, SERVED)
        async with pool.acquire() as conn:
            await conn.execute("UPDATE meta.chain_watermarks SET value = 'not json' "
                               "WHERE key = $1", catalogue_record.record_key(PRODUCTS))
        (issue,) = inv.check_chain_invariants(await _facts(pool))
        assert issue.check_name == inv.UNWATCHED
        assert "WriteRecordUnreadable" in issue.description
