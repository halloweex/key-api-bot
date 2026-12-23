"""Revision 0051 on a real Postgres: К2's shadow dropped, everything beside it
left as it was, and the journal production holds carried through.

The suite's database is at the head. The revision's way down and way up, as
Alembic renders them, run inside a transaction that is always rolled back.

- The thirteen `*_rust` tables are gone, made again by the way down as copies
  of today's landings, empty, and gone again by the way up; К3's five tables
  and the journal are the same tables throughout.
- Of the state rows and the watermarks, К2's shadow's alone go.
- A journal an older image left behind loses the shadow's batches to the
  revision and what is past its bound to the first trim, and the watch says
  what still waits and what was refused today.

What the revision sends, statement by statement, is
`tests/unit/test_k2_shadow_drop_revision.py`. Each test names the mutation it
kills.
"""
from __future__ import annotations

import os
import re
from functools import lru_cache
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from core import k2_journal, k2_watch, pg, rust_k3_shadow
from tests import migration_replay as replay
from tests.helpers.alembic_sql import _alembic_sql
from tests.helpers.k2_journal_rows import (
    DAY, HOUR, LATE, MINUTE, OWED, REFUSED, WRITTEN, OnConnection, bodies, clear, ids, put)

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

HERE = "0051_k2_shadow_drop"
BEFORE = "0050_warehouse_stocks"
MADE = replay.load(replay.VERSIONS / "0041_k2_shadow.py")
K3 = replay.load(replay.VERSIONS / "0049_k3_shadow.py")
JOURNAL = ("meta.k2_journal", "meta.k2_payloads")


@lru_cache(maxsize=None)
def _down() -> str:
    return _alembic_sql("downgrade", f"{HERE}:{BEFORE}")


@lru_cache(maxsize=None)
def _up() -> str:
    return _alembic_sql("upgrade", f"{BEFORE}:{HERE}")


@pytest_asyncio.fixture
async def conn():
    """A connection at 0051, in a transaction rolled back whatever happens."""
    held = await asyncpg.connect(DSN)
    whole = held.transaction()
    await whole.start()
    try:
        if pg.REQUIRED_REVISION != HERE:
            await held.execute(_alembic_sql("downgrade", f"{pg.REQUIRED_REVISION}:{HERE}"))
        yield held
    finally:
        await whole.rollback()
        await held.close()


async def _oids(conn, tables) -> dict:
    """The tables that exist, each by its oid: another one is another table."""
    found = {t: await conn.fetchval("SELECT to_regclass($1)::oid", t) for t in tables}
    return {t: oid for t, oid in found.items() if oid is not None}


async def _columns(conn, table: str) -> list:
    return [tuple(r) for r in await conn.fetch(
        "SELECT attname, format_type(atttypid, atttypmod), attnotnull FROM pg_attribute "
        "WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
        table)]


async def _workers(conn, tables) -> dict:
    """What `ks_rust_worker` may do on each table it was granted."""
    rows = await conn.fetch(
        "SELECT c.relnamespace::regnamespace || '.' || c.relname AS name, "
        "array_agg(a.privilege_type::text) AS held FROM pg_class c, aclexplode(c.relacl) a "
        "JOIN pg_roles r ON r.oid = a.grantee WHERE r.rolname = 'ks_rust_worker' "
        "AND c.oid = ANY($1::regclass[]) GROUP BY 1", list(tables))
    return {r["name"]: set(r["held"]) for r in rows}


def _granted_by_0041() -> dict:
    found = (re.fullmatch(r"GRANT (.+) ON (\S+) TO ks_rust_worker", g)
             for g in MADE.SHADOW_GRANTS)
    return {m[2]: set(m[1].split(", ")) for m in found if m}


@pytest.mark.asyncio
async def test_down_and_up_again_make_and_drop_the_shadow_alone(conn):
    """Kills: a shadow table the revision leaves behind or the way down
    forgets, К3's tables or the journal dropped and made again without their
    rows, a copy whose columns are not its landing's of today, and a way down
    an older worker may not write to."""
    assert await _oids(conn, MADE.SHADOWS) == {}
    others = (*K3.SHADOWS.values(), *JOURNAL)
    standing = await _oids(conn, others)
    assert set(standing) == set(others)
    journal = [await _columns(conn, t) for t in JOURNAL]

    await conn.execute(_down())
    await pg.require_revision(BEFORE, conn=conn)
    assert set(await _oids(conn, MADE.SHADOWS)) == set(MADE.SHADOWS)
    for shadow in MADE.SHADOWS:
        assert await conn.fetchval(f"SELECT count(*) FROM {shadow}") == 0, shadow
        assert await _columns(conn, shadow) == await _columns(
            conn, shadow.removesuffix("_rust")), shadow
    # The movements' copy draws its ids from a sequence of its own.
    assert await conn.fetchval(
        "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef "
        "WHERE adrelid = 'app.stock_movements_rust'::regclass AND adnum = 1") == (
        "nextval('app.stock_movements_rust_id_seq'::regclass)")
    # On a server without the worker's login no revision grants it anything.
    login = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ks_rust_worker')")
    assert set(_granted_by_0041()) == set(MADE.SHADOWS)
    assert await _workers(conn, MADE.SHADOWS) == (_granted_by_0041() if login else {})
    assert await _oids(conn, others) == standing

    await conn.execute(_up())
    await pg.require_revision(HERE, conn=conn)
    assert await _oids(conn, (*MADE.SHADOWS, "app.stock_movements_rust_id_seq")) == {}
    assert await _oids(conn, others) == standing
    assert [await _columns(conn, t) for t in JOURNAL] == journal


# What the worker's К2 shadow stamped, and the journal of its batches.
K2_STATES = {
    "rust_shadow.bronze.expense_types", "rust_shadow.bronze.managers",
    "rust_shadow.bronze.categories", "rust_shadow.bronze.products",
    "rust_shadow.bronze.offers", "rust_shadow.bronze.offer_stocks",
    "rust_shadow.bronze.orders", "rust_shadow.bronze.order_products",
    "rust_shadow.bronze.expenses", "rust_shadow.bronze.buyers", "rust_shadow.k2.journal"}
OTHER_STATES = {
    # К1's, К3's, and the live ones: the landings', the hand-over's, К1's.
    "rust_shadow.clickhouse.silver_orders", "rust_shadow.clickhouse.gold_daily_revenue",
    "rust_shadow.clickhouse.order_versions", *rust_k3_shadow.SHADOW_STATES,
    "bronze.orders", "bronze.buyers", "rust_k2.live", "clickhouse.silver_orders"}
K2_KEYS = {"rust_shadow:k2:seed"}
OTHER_KEYS = {"executor:k2:orders", "executor:ch_sync", "owner:bronze.orders",
              "last_sync_orders", "writes:bronze.products"}


@pytest.mark.asyncio
async def test_of_the_state_only_the_shadows_own_rows_go(conn):
    """Kills: a pattern (`rust_shadow.%`) in place of the names, which forgets
    when К3 was seeded and what К1 shipped, and a row of К2's left behind: the
    seed's, which the worker still running reads before anything else."""
    await conn.execute(_down())
    await conn.executemany(
        "INSERT INTO meta.mirror_state (table_name) VALUES ($1) ON CONFLICT DO NOTHING",
        [(row,) for row in sorted(K2_STATES | OTHER_STATES)])
    await conn.executemany(
        "INSERT INTO meta.chain_watermarks (key, value) VALUES ($1, 'x') ON CONFLICT DO NOTHING",
        [(key,) for key in sorted(K2_KEYS | OTHER_KEYS)])

    async def standing():
        return ({r[0] for r in await conn.fetch("SELECT table_name FROM meta.mirror_state")},
                {r[0] for r in await conn.fetch("SELECT key FROM meta.chain_watermarks")})

    states, keys = await standing()
    await conn.execute(_up())
    after = await standing()
    assert states - after[0] == K2_STATES and keys - after[1] == K2_KEYS
    assert OTHER_STATES <= after[0] and OTHER_KEYS <= after[1]


@pytest.mark.asyncio
async def test_a_journal_from_before_the_revision_is_carried_through(conn):
    """At 0050, as the images before 0051 leave it: batches the worker wrote,
    owes and refused, one it wrote after its step stopped waiting, one nobody
    will answer, and two journalled for the shadow. The revision deletes the
    shadow's two and nothing else; the first night's trim takes what is past
    its bound; the watch says what is left to say. Kills: the live batches
    deleted with the shadow's, a batch the worker still owes lost to the
    trim, and a finding for a batch nothing is wrong with."""
    await conn.execute(_down())
    await clear(conn)
    # Payload 0 is named by three of them; every other by one.
    p = [{"id": n, "text": "вигадане"} for n in range(11)]
    old = await put(conn, "orders", payloads=[p[0], p[1]], handed=4 * DAY, answered=4 * DAY,
                    answer=WRITTEN)
    young = await put(conn, "orders", payloads=[p[0], p[2]], handed=2 * HOUR,
                      claimed=2 * HOUR, answered=2 * HOUR, answer=WRITTEN)
    late = await put(conn, "categories", payloads=[p[3]], handed=5 * DAY, claimed=4 * DAY,
                     answered=4 * DAY, answer=LATE)
    claimed = await put(conn, "stocks", payloads=[p[4]], handed=6 * HOUR, claimed=6 * HOUR,
                        answer=OWED)
    unclaimed = await put(conn, "expense-types", payloads=[p[5]], handed=2 * DAY, answer=OWED)
    refused = await put(conn, "products", payloads=[p[6]], handed=9 * DAY, answered=9 * DAY,
                        answer=REFUSED)
    refused_today = await put(conn, "products", payloads=[p[7]], handed=3 * HOUR,
                              answered=3 * HOUR, answer=REFUSED)
    orphan = await put(conn, "buyers", payloads=[p[8]], handed=2 * HOUR)
    replayed = await put(conn, "orders", payloads=[p[0], p[9]], handed=3 * DAY,
                         answered=3 * DAY, answer={"orders": 2}, live=False)
    unreplayed = await put(conn, "offers", payloads=[p[10]], handed=3 * DAY, live=False)
    live = [old, young, late, claimed, unclaimed, refused, refused_today, orphan]
    assert await ids(conn) == [*live, replayed, unreplayed]

    await conn.execute(_up())
    assert await ids(conn) == live
    # Their payloads wait for the trim, which asks who else names each.
    assert await bodies(conn) == list(range(11))

    async def said():
        with patch("core.pg.get_pool", new=AsyncMock(return_value=OnConnection(conn))):
            return k2_watch.judge(await k2_watch.read_facts())

    assert ("k2_journal_untrimmed", 1) in [(i.check_name, i.count) for i in await said()]
    assert await k2_journal.trim(conn) == {"batches": 2, "payloads": 4}
    assert await ids(conn) == [young, late, claimed, unclaimed, refused, refused_today]
    # Payload 0 stays with `young`; the one `old` alone named, the orphan's
    # and the shadow's two are gone.
    assert await bodies(conn) == [0, 2, 3, 4, 5, 6, 7]

    found = await said()
    assert [(i.check_name, i.table_name, i.count) for i in found] == [
        ("rust_k2_live_waits", "expense-types", 1), ("rust_k2_live_waits", "stocks", 1),
        ("rust_k2_live_refused", "products", 1)]
    for issue, entry, minutes in zip(found, (unclaimed, claimed, refused_today),
                                     (2 * DAY // MINUTE, 6 * HOUR // MINUTE, None)):
        assert f"(id {entry})" in issue.description
        assert minutes is None or f"for {minutes} min" in issue.description
