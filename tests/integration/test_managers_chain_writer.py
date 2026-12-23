"""Chain 5: the manager classification and stats, against a real Postgres.

What the writer has to survive, each measured on PostgreSQL 17.2 before it was
built (chain 5's design, M1–M11), and each with the mutation it kills:

- a sync never puts the retail seed over a human's classification, and every
  manager lands with a baseline interval in the same transaction;
- a classification closes, replaces and opens in one transaction, and a
  failure in the middle leaves all of it — and the owner rows — as they were;
- two classifications of one manager in flight at once leave one open
  interval, because one advisory lock serialises every writer;
- a backdate behind the manager's latest change is refused before the latch,
  and again under the lock when the later change lands while it waits;
- a manager Postgres would refuse is left out of its batch, a manager served
  twice lands once with its later version, and a classification of a manager
  Postgres does not hold is refused;
- the writes Silver reads raise the derivation signal, and the stats do not;
- the stats count each order on its Kyiv date whatever the session's zone;
- the replica stands down on the flag and on an owner row alone;
- the standing watch's one read reports each seeded shape;
- the dashboard's `{managers}` join and the route follow the chain.

Everything goes through the repository methods every caller reaches. Since
step 14's S14-00 the chain writes Postgres whatever its flag says, with no
precondition; the copy-back's round trip, the handover before and after a
flip, the replica's control and the DuckDB halves went with the DuckDB path.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
from datetime import date, datetime, timezone
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from core import chain_latch, pg_managers_write

# What DuckDB's `get_all_managers` answered per manager, until S14-11.
DUCKDB_MANAGER_KEYS = {"id", "name", "email", "status", "is_retail",
                       "first_order_date", "last_order_date", "order_count",
                       "synced_at"}

DSN = os.getenv("KS_PG_DSN")
pytestmark = [pytest.mark.usefixtures("the_worker_stands_in"),
              pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")]

CHAIN = pg_managers_write.CHAIN
ENV = pg_managers_write.WRITE_ENV
BASELINE = date(1970, 1, 1)
# Order ids far from anything another test commits.
ORDER_IDS = (970_000_001, 970_000_002, 970_000_003)


async def _clean(pool):
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM app.manager_classifications")
        await conn.execute("DELETE FROM bronze.managers")
        await conn.execute("DELETE FROM bronze.orders WHERE id = ANY($1::int[])",
                           list(ORDER_IDS))
        await conn.execute("DELETE FROM silver.orders WHERE id = ANY($1::int[])",
                           list(ORDER_IDS))
        # Left behind, an owner row reads in the next module as a chain owning
        # a table with no local marker.
        await conn.execute("DELETE FROM meta.chain_watermarks "
                           "WHERE key LIKE 'owner:%' OR key = 'last_sync_managers'")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name IN "
                           "('bronze.managers', 'app.manager_classifications')")


@pytest_asyncio.fixture
async def stores(tmp_path, monkeypatch):
    """A real DuckDB, a live Postgres, the landing mirror on, and no chain
    flag set (none routes anything since step 14's S14-11)."""
    from core.store import AnalyticsStore

    monkeypatch.setenv("KS_PG_DSN", DSN)
    monkeypatch.setenv("KS_MIRROR_LANDING", "on")
    store = AnalyticsStore()
    pool = await asyncpg.create_pool(DSN, min_size=2, max_size=6)
    await _clean(pool)
    # The writers raise the derivation signal; put it back as it was.
    signal = await pool.fetchrow(
        "SELECT requested, built, requested_at, built_at FROM meta.derivation_signal "
        "WHERE layer = 'warehouse'")
    with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
            patch("core.pg.require_revision", new=AsyncMock()):
        yield store, pool, monkeypatch
    await _clean(pool)
    if signal is not None:
        await pool.execute(
            "UPDATE meta.derivation_signal SET requested = $1, built = $2, "
            "requested_at = $3, built_at = $4 WHERE layer = 'warehouse'", *signal)
    await pool.close()


async def _pg_managers(pool):
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, name, is_retail, first_order_date, last_order_date, "
            "order_count FROM bronze.managers ORDER BY id")
    return {r["id"]: dict(r) for r in rows}


async def _pg_intervals(pool, manager_id=None):
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT manager_id, valid_from, valid_to, is_retail, set_by, note "
            "FROM app.manager_classifications "
            "WHERE $1::int IS NULL OR manager_id = $1 ORDER BY manager_id, valid_from",
            manager_id)
    return [tuple(r) for r in rows]




def _open(intervals, manager_id):
    return [i for i in intervals if i[0] == manager_id and i[2] is None]


async def _requested(pool) -> int:
    """How many derivations have been asked for: the signal Silver is
    rebuilt on."""
    return await pool.fetchval(
        "SELECT requested FROM meta.derivation_signal WHERE layer = 'warehouse'")


async def _until_waiting_for_the_chain_lock(pool, timeout_s: float = 5.0) -> None:
    """Until some session waits for the chain's advisory lock, as Postgres
    reports it (a bigint key is `classid` high, `objid` low)."""
    key = pg_managers_write.CHAIN_LOCK_KEY
    deadline = asyncio.get_running_loop().time() + timeout_s
    while not await pool.fetchval(
            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
            "AND (classid::bigint << 32 | objid::bigint) = $1", key):
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("nobody waited for the chain's lock")
        await asyncio.sleep(0.02)


@contextlib.asynccontextmanager
async def _intervals_refused_from(pool, day: date):
    """Postgres refuses any interval inserted from `day`, by a trigger on the
    test database: a failure the writer meets mid-transaction, whatever its
    statements look like. Dropped on the way out."""
    async with pool.acquire() as conn:
        await conn.execute(
            "CREATE OR REPLACE FUNCTION app.t_refuse_classification() "
            "RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$")
        await conn.execute(
            "CREATE TRIGGER t_refuse_classification BEFORE INSERT "
            "ON app.manager_classifications FOR EACH ROW "
            f"WHEN (NEW.valid_from = DATE '{day.isoformat()}') "
            "EXECUTE FUNCTION app.t_refuse_classification()")
    try:
        yield
    finally:
        async with pool.acquire() as conn:
            await conn.execute("DROP TRIGGER IF EXISTS t_refuse_classification "
                               "ON app.manager_classifications")
            await conn.execute("DROP FUNCTION IF EXISTS app.t_refuse_classification()")


class _Conn:
    """A live connection, except that `pause_after` holds the writer after
    that statement — so a test can stage a race where it means to."""

    def __init__(self, conn, *, pause_after=None, paused=None):
        self._conn = conn
        self.pause_after, self.paused = pause_after, paused

    async def execute(self, sql, *args):
        out = await self._conn.execute(sql, *args)
        if self.pause_after and sql.startswith(self.pause_after):
            self.paused.set()
            await asyncio.sleep(0.5)
        return out

    def __getattr__(self, name):
        return getattr(self._conn, name)


class _Pool:
    def __init__(self, live, **conn_kwargs):
        self._live, self._kwargs = live, conn_kwargs

    def acquire(self, *args, **kwargs):
        ctx, kw = self._live.acquire(*args, **kwargs), self._kwargs

        class _Ctx:
            async def __aenter__(self_inner):
                return _Conn(await ctx.__aenter__(), **kw)

            async def __aexit__(self_inner, *exc):
                return await ctx.__aexit__(*exc)
        return _Ctx()

    def __getattr__(self, name):
        return getattr(self._live, name)


class TestTheSyncNeverRevertsAHuman:
    @pytest.mark.asyncio
    async def test_a_classification_survives_the_next_sync_and_a_new_manager_lands_classified(
            self, stores):
        """M4. Mutation: `is_retail = EXCLUDED.is_retail` in the conflict
        update, or the baseline seed removed."""
        store, pool, env = stores
        env.setenv(ENV, "postgres")

        await store.upsert_managers([{"id": 34, "name": "Олена"}])
        assert chain_latch.latched(CHAIN)
        await store.set_manager_retail_status(34, True, date(2026, 10, 7), 1, "retail now")
        await store.upsert_managers([{"id": 34, "name": "Олена П."}, {"id": 41, "name": "New"}])

        managers = await _pg_managers(pool)
        assert managers[34]["is_retail"] is True and managers[34]["name"] == "Олена П."
        assert managers[41]["is_retail"] is False
        intervals = await _pg_intervals(pool)
        assert (41, BASELINE, None, False, None,
                "baseline frozen from managers.is_retail") in intervals
        # The manager and its baseline in one transaction, and in it the
        # owner rows were already claimed by the first write.
        async with pool.acquire() as conn:
            pair = await conn.fetch(
                "SELECT xmin::text AS x FROM bronze.managers WHERE id = 41 "
                "UNION ALL SELECT xmin::text FROM app.manager_classifications "
                "WHERE manager_id = 41")
            owners = await conn.fetch("SELECT key FROM meta.chain_watermarks "
                                      "WHERE key LIKE 'owner:%'")
        assert len({r["x"] for r in pair}) == 1
        assert {r["key"] for r in owners} == {"owner:bronze.managers",
                                              "owner:app.manager_classifications"}
        # Nothing reached DuckDB.

    @pytest.mark.asyncio
    async def test_a_manager_the_replica_carried_without_a_baseline_gets_one(self, stores):
        """M2: DuckDB seeds only at a boot, so the replica can carry a manager
        with no interval. Mutation: seed only the batch's ids."""
        store, pool, env = stores
        async with pool.acquire() as conn:
            await conn.execute("INSERT INTO bronze.managers (id, name, is_retail) "
                               "VALUES (17, 'Inherited', TRUE)")
        env.setenv(ENV, "postgres")
        await store.upsert_managers([{"id": 50, "name": "Other"}])
        assert _open(await _pg_intervals(pool), 17) == [
            (17, BASELINE, None, True, None, "baseline frozen from managers.is_retail")]
        before = await _pg_intervals(pool)
        await store.upsert_managers([{"id": 50, "name": "Other"}])
        assert await _pg_intervals(pool) == before, "the seed is not idempotent"


class TestAClassification:
    async def _seeded(self, stores, mid=34):
        store, pool, env = stores
        env.setenv(ENV, "postgres")
        await store.upsert_managers([{"id": mid, "name": "M"}])
        return store, pool

    @pytest.mark.asyncio
    async def test_forward_closes_opens_and_sets_together(self, stores):
        store, pool = await self._seeded(stores)
        await store.set_manager_retail_status(34, True, date(2026, 6, 1), 7, "why")
        assert await _pg_intervals(pool, 34) == [
            (34, BASELINE, date(2026, 6, 1), False, None,
             "baseline frozen from managers.is_retail"),
            (34, date(2026, 6, 1), None, True, 7, "why")]
        assert (await _pg_managers(pool))[34]["is_retail"] is True

    @pytest.mark.asyncio
    async def test_a_failure_before_the_insert_leaves_everything_as_it_was(self, stores):
        """One transaction: Postgres refuses the new interval after the open
        one was closed, and nothing of the write is left. Mutation: split the
        statements into autocommits — the manager would be left with no open
        interval, every order from that date on `internal`."""
        store, pool, _env = stores
        async with pool.acquire() as conn:
            await conn.execute("INSERT INTO bronze.managers (id, name) VALUES (34, 'M')")
            await conn.execute(
                "INSERT INTO app.manager_classifications (manager_id, is_retail, "
                "valid_from, set_at) VALUES (34, FALSE, '1970-01-01', now())")
        before = await _pg_intervals(pool)
        async with _intervals_refused_from(pool, date(2026, 6, 1)):
            with pytest.raises(asyncpg.PostgresError):
                await store.set_manager_retail_status(34, True, date(2026, 6, 1), 7, None)
        assert await _pg_intervals(pool) == before
        assert (await _pg_managers(pool))[34]["is_retail"] is False
        async with pool.acquire() as conn:
            assert await conn.fetchval(
                "SELECT count(*) FROM meta.chain_watermarks WHERE key LIKE 'owner:%'") == 0

    @pytest.mark.asyncio
    async def test_the_same_date_twice_is_one_row(self, stores):
        """M1b. Mutation: drop the DELETE — the primary key refuses the second."""
        store, pool = await self._seeded(stores)
        await store.set_manager_retail_status(34, True, date(2026, 6, 1), 7, "a")
        await store.set_manager_retail_status(34, False, date(2026, 6, 1), 7, "b")
        assert await _pg_intervals(pool, 34) == [
            (34, BASELINE, date(2026, 6, 1), False, None,
             "baseline frozen from managers.is_retail"),
            (34, date(2026, 6, 1), None, False, 7, "b")]

    @pytest.mark.asyncio
    async def test_two_in_flight_at_once_leave_one_open_interval(self, stores):
        """M5's interleaving: A holds the baseline it just closed when B
        starts. Without the advisory lock B's close finds nothing open once A
        commits and B opens a second interval (measured: 2 open). Mutation:
        drop the lock."""
        store, pool = await self._seeded(stores)
        paused = asyncio.Event()
        a_pool = _Pool(pool, pause_after="UPDATE app.manager_classifications",
                       paused=paused)
        with patch("core.pg.get_pool", new=AsyncMock(side_effect=[a_pool, pool])):
            a = asyncio.ensure_future(
                store.set_manager_retail_status(34, True, date(2026, 6, 1), 1, "A"))
            await asyncio.wait_for(paused.wait(), 5)
            b = asyncio.ensure_future(
                store.set_manager_retail_status(34, False, date(2026, 6, 2), 2, "B"))
            await asyncio.gather(a, b)
        intervals = await _pg_intervals(pool, 34)
        assert len(_open(intervals, 34)) == 1, intervals
        assert _open(intervals, 34)[0][1:4] == (date(2026, 6, 2), None, False)
        assert (await _pg_managers(pool))[34]["is_retail"] is False

    @pytest.mark.asyncio
    async def test_a_backdate_behind_the_latest_change_is_refused_and_latches_nothing(
            self, stores):
        """OD-C5-1 (a). DuckDB writes two open intervals here (M1). On a
        chain that has never written, the refusal must not latch it."""
        store, pool, env = stores
        async with pool.acquire() as conn:
            await conn.execute("INSERT INTO bronze.managers (id, name) VALUES (34, 'M')")
            await conn.execute(
                "INSERT INTO app.manager_classifications (manager_id, is_retail, "
                "valid_from, valid_to, set_at) VALUES "
                "(34, FALSE, '1970-01-01', '2026-03-01', now()), "
                "(34, TRUE, '2026-03-01', NULL, now())")
        env.setenv(ENV, "postgres")
        before = await _pg_intervals(pool)
        with pytest.raises(pg_managers_write.BackdateBehindLatest):
            await store.set_manager_retail_status(34, False, date(2026, 1, 1), 1, None)
        assert await _pg_intervals(pool) == before
        assert not chain_latch.marker_path(CHAIN).exists()


class TestWhatPostgresWouldRefuse:
    @pytest.mark.asyncio
    async def test_a_manager_postgres_would_refuse_is_skipped_and_the_rest_lands(self, stores):
        """A NUL in a name, an id past INTEGER, a lone surrogate in an email:
        each is left out, and the one valid manager lands with its baseline.
        Mutation: drop any of the refusals — Postgres refuses the batch."""
        store, pool, _env = stores
        written = await store.upsert_managers([
            {"id": 1, "name": "M"},
            {"id": 2, "name": "a\x00b"},
            {"id": 2 ** 31, "name": "M"},
            {"id": 3, "name": "M", "email": "\ud800"},
        ])
        assert written == 1
        assert list(await _pg_managers(pool)) == [1]
        assert await _pg_intervals(pool) == [
            (1, BASELINE, None, False, None, "baseline frozen from managers.is_retail")]

    @pytest.mark.asyncio
    async def test_a_manager_served_twice_is_written_once_with_the_later_version(
            self, stores):
        store, pool, _env = stores
        written = await store.upsert_managers(
            [{"id": 9, "name": "old"}, {"id": 1, "name": "M"}, {"id": 9, "name": "new"}])
        assert written == 2
        assert {i: m["name"] for i, m in (await _pg_managers(pool)).items()} == {
            1: "M", 9: "new"}


class TestTheDerivationSignal:
    """Silver derives `sales_type` from `is_retail` and the intervals, so a
    write of either owes it a rebuild; the stats are read by nothing Silver
    derives. A classification's signal is
    `test_the_route_writes_postgres_marks_the_derivation_and_lists_it`'s."""

    @pytest.mark.asyncio
    async def test_a_new_manager_raises_it_and_the_stats_do_not(self, stores):
        store, pool, _env = stores
        before = await _requested(pool)
        await store.upsert_managers([{"id": 41, "name": "New"}])
        assert await _requested(pool) == before + 1

        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO bronze.orders (id, source_id, status_id, grand_total, "
                "ordered_at, manager_id) VALUES ($1, 1, 1, 10, now(), 41)", ORDER_IDS[0])
        assert await store.update_manager_stats() >= 1
        assert (await _pg_managers(pool))[41]["order_count"] == 1
        assert await _requested(pool) == before + 1


class TestAClassificationThatCannotLand:
    @pytest.mark.asyncio
    async def test_a_manager_postgres_does_not_hold_is_refused_and_latches_nothing(
            self, stores):
        """Without the check the writer would store an interval for nobody:
        nothing ties the intervals to the managers in the schema."""
        store, pool, _env = stores
        with pytest.raises(pg_managers_write.ManagerNotFound):
            await store.set_manager_retail_status(99, True, date(2026, 5, 1), 1, None)
        assert await _pg_intervals(pool) == []
        assert not chain_latch.marker_path(CHAIN).exists()

    @pytest.mark.asyncio
    async def test_a_later_change_that_lands_while_it_waits_for_the_lock_wins(
            self, stores):
        """The writer reads the manager's latest change, then waits for the
        chain's lock. A classification from a later date commits in that
        wait: the backdate is refused inside the lock and the intervals stay
        as the other write left them. Mutation: drop the re-check under the
        lock — two open intervals, and the manager's current answer moved."""
        store, pool, _env = stores
        await store.upsert_managers([{"id": 34, "name": "M"}])
        holder = await asyncpg.connect(DSN)
        backdate = None
        try:
            await holder.execute("SELECT pg_advisory_lock($1)", pg_managers_write.CHAIN_LOCK_KEY)
            backdate = asyncio.ensure_future(store.set_manager_retail_status(
                34, False, date(2026, 5, 1), 1, "late"))
            await _until_waiting_for_the_chain_lock(pool)
            # The other admin's classification, retail from 1 June, committed
            # while the first one waits.
            async with pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        "UPDATE app.manager_classifications SET valid_to = '2026-06-01' "
                        "WHERE manager_id = 34 AND valid_to IS NULL")
                    await conn.execute(
                        "INSERT INTO app.manager_classifications (manager_id, is_retail, "
                        "valid_from, set_by, set_at, note) "
                        "VALUES (34, TRUE, '2026-06-01', 2, now(), 'first')")
                    await conn.execute(
                        "UPDATE bronze.managers SET is_retail = TRUE WHERE id = 34")
            landed = await _pg_intervals(pool, 34)
            await holder.execute("SELECT pg_advisory_unlock($1)", pg_managers_write.CHAIN_LOCK_KEY)
            with pytest.raises(pg_managers_write.BackdateBehindLatest):
                await asyncio.wait_for(backdate, 10)
        finally:
            await holder.close()
            # On a failure above, let the writer finish before the fixture
            # cleans up, so nothing it writes outlives the test.
            if backdate is not None and not backdate.done():
                await asyncio.wait([backdate], timeout=10)
        assert await _pg_intervals(pool, 34) == landed
        assert (await _pg_managers(pool))[34]["is_retail"] is True


class TestTheStats:
    @pytest.mark.asyncio
    async def test_each_order_counts_on_its_kyiv_date_in_a_utc_session(self, stores):
        """M3. Mutation: `ordered_at::date` — a day early for every order
        between 00:00 and 03:00 Kyiv. (That DuckDB, under Kyiv, agreed was
        the other half until step 14's S14-00, which routes nothing to it.)"""
        store, pool, env = stores
        stamps = (datetime(2026, 2, 28, 22, 30, tzinfo=timezone.utc),
                  datetime(2026, 7, 31, 21, 15, tzinfo=timezone.utc))
        async with pool.acquire() as conn:
            assert await conn.fetchval("SHOW timezone") == "UTC"
            await conn.execute("INSERT INTO bronze.managers (id, name) VALUES (7, 'M')")
            for oid, at in zip(ORDER_IDS, stamps):
                await conn.execute(
                    "INSERT INTO bronze.orders (id, source_id, status_id, grand_total, "
                    "ordered_at, manager_id) VALUES ($1, 1, 1, 10, $2, 7)", oid, at)
        env.setenv(ENV, "postgres")
        assert await store.update_manager_stats() >= 1
        row = (await _pg_managers(pool))[7]
        assert (row["first_order_date"], row["last_order_date"], row["order_count"]) == (
            date(2026, 3, 1), date(2026, 8, 1), 2)


class TestTheStandingWatchReadsTheShape:
    @pytest.mark.asyncio
    async def test_each_seeded_shape_is_reported_once(self, stores):
        """M11's seeds, through `read_facts`. Mutation: any SQL predicate."""
        from core import pg_chain_invariants as inv

        store, pool, _env = stores
        stamp = chain_latch.latch(CHAIN)
        async with pool.acquire() as conn:
            # The handover the "from the latch on" watch measures from is the
            # owner rows since step 14's S14-11, not the local marker.
            await chain_latch.claim(conn, pg_managers_write.CHAIN_TABLES, stamp)
            await conn.execute(
                "INSERT INTO bronze.managers (id, name, is_retail) VALUES "
                "(1,'clean',TRUE),(2,'overlap',FALSE),(3,'gap',FALSE),"
                "(4,'closed-only',TRUE),(5,'none',FALSE),(6,'disagree',FALSE),"
                "(7,'two-open',FALSE),(8,'future',TRUE)")
            await conn.execute(
                "INSERT INTO app.manager_classifications "
                "(manager_id, is_retail, valid_from, valid_to, set_at) VALUES "
                "(1,TRUE,'1970-01-01',NULL,now()),"
                "(2,FALSE,'1970-01-01','2026-03-01',now()),(2,FALSE,'2026-01-01',NULL,now()),"
                "(3,FALSE,'1970-01-01','2026-01-01',now()),(3,FALSE,'2026-02-01',NULL,now()),"
                "(4,TRUE,'1970-01-01','2026-04-01',now()),"
                "(6,TRUE,'1970-01-01',NULL,now()),"
                "(7,FALSE,'1970-01-01','2026-03-01',NULL),(7,FALSE,'2026-01-01',NULL,now()),"
                "(7,TRUE,'2026-03-01',NULL,now()),"
                "(8,FALSE,'1970-01-01','2099-01-01',now()),(8,TRUE,'2099-01-01',NULL,now()),"
                "(99,TRUE,'1970-01-01',NULL,now())")
        facts = await inv.read_facts(pool=pool)
        m = facts.managers
        assert isinstance(m, inv.Managers), facts
        assert (m.unclassified, m.open_wrong, m.broken, m.disagree, m.orphans) == (
            (5,), (4, 7), (2, 3, 7), (6, 7), (99,))
        assert m.nulls.counts == {"set_at": 1} and m.managers == 8
        found = {i.check_name for i in inv.check_chain_invariants(facts)}
        assert {inv.MANAGER_UNCLASSIFIED, inv.MANAGER_OPEN_INTERVAL,
                inv.MANAGER_INTERVALS_BROKEN, inv.MANAGER_RETAIL_DISAGREES,
                inv.COLUMN_NULL} <= found


class TestTheReadsFollow:

    @pytest.mark.asyncio
    async def test_the_route_writes_postgres_marks_the_derivation_and_lists_it(
            self, stores, monkeypatch):
        """End to end, KS_PG_DERIVE=own: the decision in Postgres, the signal
        raised in its transaction, DuckDB untouched, the list from Postgres."""
        import time as _time

        import httpx

        from core.permissions import ADMIN_USER_IDS
        from web.main import app
        from web.routes.api._deps import limiter
        from web.routes.auth import SESSION_COOKIE, create_session_data, session_serializer

        store, pool, env = stores
        env.setenv(ENV, "postgres")
        await store.upsert_managers([{"id": 34, "name": "M"}])
        async with pool.acquire() as conn:
            requested = await conn.fetchval(
                "SELECT requested FROM meta.derivation_signal WHERE layer = 'warehouse'")

        async def get():
            return store
        monkeypatch.setattr("web.routes.api.admin.get_store", get)
        monkeypatch.setattr(store, "get_manager_sales_365d", AsyncMock(return_value=[]))
        limiter.reset()
        admin = sorted(ADMIN_USER_IDS)[0]
        cookie = session_serializer.dumps(create_session_data(
            {"id": str(admin), "first_name": "T", "last_name": "U", "username": "t",
             "auth_date": str(int(_time.time()))}, role="admin"))
        # In this test's own loop: the pool the writer is handed belongs to
        # it, and TestClient would run the app in another.
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                         base_url="http://test",
                                         cookies={SESSION_COOKIE: cookie}) as client:
                res = await client.post("/api/managers/34/retail-status?is_retail=true"
                                        "&effective_from=2026-10-07")
                assert res.status_code == 200, res.text
                listed = (await client.get("/api/managers")).json()["managers"]
        finally:
            limiter.reset()
        # No `replica` since step 14's S14-13: the route called the
        # classification copy, `{"skipped": "stood down: …"}` under the chain,
        # until it went with `core.pg_replication`.
        assert "replica" not in res.json()
        assert _open(await _pg_intervals(pool), 34)[0][1:4] == (date(2026, 10, 7), None, True)
        async with pool.acquire() as conn:
            assert await conn.fetchval(
                "SELECT requested FROM meta.derivation_signal "
                "WHERE layer = 'warehouse'") == requested + 1
        assert [(m["id"], m["is_retail"]) for m in listed] == [(34, True)]


    @pytest.mark.asyncio
    async def test_a_classification_without_a_date_runs_from_today_in_kyiv(self, stores):
        """The owner's decision of 2026-08-20: a reclassification restates no
        past report unless a date is asked for. With none, the open interval
        is closed and the new one opened at today's Kyiv date, and the
        admin's id is the one recorded."""
        from tests.helpers.app_client import signed_in
        from tests.helpers.managers_fixture import today_in_kyiv

        store, pool, _env = stores
        await store.upsert_managers([{"id": 34, "name": "M"}])
        before = today_in_kyiv()
        async with signed_in("admin") as admin:
            res = await admin.post("/api/managers/34/retail-status",
                                   params={"is_retail": "true"})
        after = today_in_kyiv()
        assert res.status_code == 200, res.text

        intervals = await _pg_intervals(pool, 34)
        today = intervals[-1][1]
        assert today in {before, after}, (today, before)
        assert intervals == [
            (34, BASELINE, today, False, None, "baseline frozen from managers.is_retail"),
            (34, today, None, True, admin.user_id, None)]
        assert (await _pg_managers(pool))[34]["is_retail"] is True


# ─── The review of chain 5 (2026-10-08) ─────────────────────────────────────


class TestTheReviewAgainstARealPostgres:
    @pytest.mark.asyncio
    async def test_the_in_lock_seed_keeps_an_inherited_retail_history_retail(self, stores):
        """A manager the replica carried with `is_retail` and no interval, then
        classified non-retail: its past stays what the seed said. Mutation:
        `WHERE FALSE AND m.id = $1` in the classification's seed — the March
        order resolves `internal` (the review's reproduction)."""
        from core.sql_dialect import POSTGRES
        from core.warehouse_sql import silver_sales_type_case

        store, pool, env = stores
        async with pool.acquire() as conn:
            await conn.execute("INSERT INTO bronze.managers (id, name, is_retail) "
                               "VALUES (17, 'Inherited retail', TRUE)")
        env.setenv(ENV, "postgres")
        await store.set_manager_retail_status(17, False, date(2026, 10, 1), 1, "wholesale now")
        assert await _pg_intervals(pool, 17) == [
            (17, BASELINE, date(2026, 10, 1), True, None,
             "baseline frozen from managers.is_retail"),
            (17, date(2026, 10, 1), None, False, 1, "wholesale now")]
        case = silver_sales_type_case(POSTGRES)
        async with pool.acquire() as conn:
            for at, expected in (("2026-03-01 12:00+00", "retail"),
                                 ("2026-10-02 12:00+00", "internal")):
                got = await conn.fetchval(
                    f"SELECT {case} FROM (SELECT 1 AS source_id, 17 AS manager_id, "
                    f"TIMESTAMPTZ '{at}' AS ordered_at) o")
                assert got == expected, (at, got)

    @pytest.mark.asyncio
    async def test_set_at_is_the_callers_clock_never_postgres_now(self, stores):
        """Chain 7a's ONE CLOCK rule: `set_at` is the copy-back's handover
        clock. Mutation: stamp `now()` in the classification's INSERT (or in
        its seed) — the stored value is then today's, not the caller's."""
        store, pool, env = stores
        async with pool.acquire() as conn:
            await conn.execute("INSERT INTO bronze.managers (id, name) VALUES (34, 'M')")
        env.setenv(ENV, "postgres")
        clock = datetime(2001, 2, 3, 4, 5, 6, tzinfo=timezone.utc)
        await pg_managers_write.set_manager_retail_status(
            34, True, date(2026, 6, 1), 7, "why", set_at=clock)
        async with pool.acquire() as conn:
            stamps = await conn.fetch(
                "SELECT valid_from, set_at FROM app.manager_classifications "
                "WHERE manager_id = 34 ORDER BY valid_from")
        assert [(r["valid_from"], r["set_at"]) for r in stamps] == [
            (BASELINE, clock), (date(2026, 6, 1), clock)]

    @pytest.mark.asyncio
    async def test_a_note_carrying_nul_is_refused_before_postgres_is_asked(
            self, stores, monkeypatch):
        """A note carrying NUL is refused before Postgres is asked; the review
        reproduced a 503 "Postgres did not answer" for it. Nothing stored.
        Through the app the edge refuses it first (`RejectNulMiddleware`,
        400); the writer's own refusal and the route's 422 for it are
        tests/unit/test_managers_chain.py's."""
        import time as _time

        import httpx

        from core.permissions import ADMIN_USER_IDS
        from web.main import app
        from web.routes.api._deps import limiter
        from web.routes.auth import SESSION_COOKIE, create_session_data, session_serializer

        store, pool, env = stores
        env.setenv(ENV, "postgres")
        await store.upsert_managers([{"id": 34, "name": "M"}])
        before = await _pg_intervals(pool)

        async def get():
            return store
        monkeypatch.setattr("web.routes.api.admin.get_store", get)
        limiter.reset()
        admin = sorted(ADMIN_USER_IDS)[0]
        cookie = session_serializer.dumps(create_session_data(
            {"id": str(admin), "first_name": "T", "last_name": "U", "username": "t",
             "auth_date": str(int(_time.time()))}, role="admin"))
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                         base_url="http://test",
                                         cookies={SESSION_COOKIE: cookie}) as client:
                res = await client.post("/api/managers/34/retail-status?is_retail=true"
                                        "&effective_from=2026-10-07&note=a%00b")
        finally:
            limiter.reset()
        assert res.status_code == 400, res.text
        assert res.json()["detail"] == "query: Must not contain a NUL character"
        assert await _pg_intervals(pool) == before

    @pytest.mark.asyncio
    async def test_the_postgres_list_has_duckdbs_shape(self, stores):
        """`GET /api/managers` reads either store, so one answer must look like
        the other — `synced_at` included. Mutation: `mirrored_at AS
        mirrored_at` in `pg_managers_read`."""
        from core import pg_managers_read

        store, pool, env = stores
        await store.upsert_managers([{"id": 34, "name": "M"}])
        pg = await pg_managers_read.fetch_all_managers()
        # DuckDB's answer, as a literal (rule 9): the keys its
        # `get_all_managers` returned, read off its DuckDB branch before step
        # 14's S14-11 deleted it.
        assert [set(r) for r in pg] == [DUCKDB_MANAGER_KEYS]
        assert pg[0]["synced_at"] is not None
