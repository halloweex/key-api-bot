"""`pg_warehouse_derive` run live by the Rust worker, on one Postgres (К3 step
4, the plan's revision 4).

A person switches the job with `scripts/job_executor.py`, which is what every
test here does: the worker works as its own login, with the grants of
production's revisions and the ones that command makes. Then:

* what the worker's run leaves is what Python's leaves, tolerance zero:
  Silver, Gold, the UTM verdicts, their log, the journal with its validation
  document, the signal and every state row, a dropped mark healed and a failed
  tail cleared among them. Over a first run and one after the data moves, each
  made by either side, so the hand-over and the way back are compared too; and
  over a run whose validation does not pass and one that fails in Gold;
* with no row, `python` or anything but exactly `rust`, nothing live moves;
* the two processes never derive at once, and no order is written beside a
  derivation: the lease and web's heavy-job lock, tried and never waited for;
* web holding that lock while it waits for this worker to write a К2 batch is
  answered, with a derivation due the whole time, and the worker's login never
  passes its four connections;
* the doors that stay Python's, the pages web raises from the worker's journal
  and the night's look at the worker's verdicts.

Runs where CI's `k3` job starts it, as `test_rust_k3_derive.py` does.
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import re
import subprocess
import time
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from core import heavy_lock, job_lease, rust_derive_live
from core.pg_utm_parse import ADVISORY_LOCK_KEY, VERDICT_COLUMNS, verdict_hash_sql
from core.utm_classify import RULE_VERSION
from tests import migration_replay
from tests.integration.test_rust_k3_derive import (
    CLEARED, COLUMNS, DSN, JOURNAL, SEED, SHADOW_GRANTS, WORKER, WORKER_BIN, _comments, _seed,
    build_orders, needs_store, needs_worker,
)

pytestmark = [needs_worker, needs_store]

ROOT = Path(__file__).resolve().parents[2]
JOB = rust_derive_live.JOB
LIVE_TABLES = ("silver.orders", "gold.daily_revenue", "silver.order_utm",
               "app.order_channel_verdicts", "meta.derivation_runs")
STATE_ROWS = ("silver.orders", "gold.daily_revenue", "silver.order_utm",
              "capture.app.order_channel_verdicts", "meta.derivation_runs",
              "meta.derivation_signal")
# What production's revisions grant the worker for К2, which it has held since
# before this step: the harness makes the login after the migrations.
K2_GRANTS = (
    f"GRANT USAGE ON SCHEMA bronze TO {WORKER}",
    *migration_replay.load(migration_replay.VERSIONS / "0041_k2_shadow.py").JOURNAL_GRANTS,
    *migration_replay.load(migration_replay.VERSIONS / "0042_k2_live.py").LIVE_GRANTS)


def _worker_env(**changes: str) -> Dict[str, str]:
    env = {**os.environ, "KS_PG_SILVER_INTERVAL_S": "0", **changes}
    env["KS_PG_DSN"] = os.environ.get("KS_K3_WORKER_PG_DSN") or os.environ["KS_PG_DSN"]
    env.pop("KS_CH_URL", None)
    return env


async def _rust(*flags: str, target: str = "live", expect: int = 0,
                **env: str) -> Dict[str, Any]:
    """`ks-worker derive --target live` once, its answer."""
    def run():
        return subprocess.run([WORKER_BIN or "", "derive", "--target", target, *flags],
                              capture_output=True, text=True, timeout=120,
                              env=_worker_env(**env))
    done = await asyncio.to_thread(run)
    assert done.stdout.strip(), done.stderr[-4000:]
    answer = json.loads(done.stdout)
    assert done.returncode == expect, (answer, done.stderr[-4000:])
    return answer


async def _python(pool, trigger: str) -> Dict[str, Any]:
    from core.scheduler import BackgroundScheduler

    return await BackgroundScheduler.__new__(BackgroundScheduler)._derive_pg_layers(pool, trigger)


async def _derive(pool, by: str, trigger: str) -> Dict[str, Any]:
    """One run by either side, journalled under `trigger`."""
    if by == "python":
        return await _python(pool, trigger)
    return await _rust(*(["--force"] if trigger == "manual" else []))


def _cli() -> Any:
    spec = importlib.util.spec_from_file_location("_k3_job_executor",
                                                  ROOT / "scripts" / "job_executor.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def _switch(executor: str) -> None:
    """As a person does it."""
    assert await _cli().run(["set", JOB, executor]) == 0


async def _raw_switch(conn, value: Optional[str]) -> None:
    if value is None:
        await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = $1",
                           job_lease.switch_key(JOB))
    else:
        await conn.execute(job_lease.WRITE_SWITCH_SQL, job_lease.switch_key(JOB), value)


@asynccontextmanager
async def _session(application_name: str = "k3-test") -> AsyncIterator[Any]:
    conn = await asyncpg.connect(DSN, server_settings={"application_name": application_name})
    try:
        yield conn
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def stores(monkeypatch):
    """The worker's login as production has it on the day of the switch: К2's
    grants and the shadow's, and no write on a live table of the derivation."""
    from core.scheduler import BackgroundScheduler

    monkeypatch.setenv(heavy_lock.SWITCH_ENV, "on")
    monkeypatch.setenv("KS_PG_SILVER_INTERVAL_S", "0")
    monkeypatch.delenv(job_lease.LEASES_ENV, raising=False)
    monkeypatch.delenv("KS_ANALYTICS_CAPTURES", raising=False)
    monkeypatch.setattr(BackgroundScheduler, "_pg_derive_ran", False)
    monkeypatch.setattr(BackgroundScheduler, "_pg_derive_started", None)
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=6)
    async with pool.acquire() as conn:
        for grant in (*K2_GRANTS, *SHADOW_GRANTS):
            await conn.execute(grant)
        await conn.execute(f"REVOKE INSERT, UPDATE, DELETE ON {', '.join(LIVE_TABLES)} "
                           f"FROM {WORKER}")
        await conn.execute("REVOKE USAGE ON SEQUENCE app.order_channel_verdicts_id_seq "
                           f"FROM {WORKER}")
        await _raw_switch(conn, None)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
            patch("core.pg.require_revision", new=AsyncMock()), \
            patch("core.alerting.resolve_group", new=AsyncMock(return_value=0)), \
            patch("core.alerting.raise_alert", new=AsyncMock(return_value=1)):
        yield pool
    async with pool.acquire() as conn:
        await _raw_switch(conn, None)
        for table in CLEARED:
            await conn.execute(f"DELETE FROM {table}")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
                           list(STATE_ROWS))
    await pool.close()


# ─── what a run leaves, comparable between two ───────────────────────────────

async def _state(pool, since: datetime) -> Dict[str, Any]:
    """Every table and row the job writes. Clocks are said as "since the run
    began", ids left out; an error is said as its stage."""
    from core.pg_gold import GOLD_COLUMNS
    from core.pg_silver import SILVER_COLUMNS
    from core.pg_utm_parse import UTM_COLUMNS

    utm = ", ".join("CASE WHEN o.updated_at IS NULL THEN NULL ELSE u.parsed_at END"
                    if c == "parsed_at" else f"u.{c}" for c in UTM_COLUMNS)
    async with pool.acquire() as conn:
        async def rows(sql: str, *args: Any) -> List[Tuple[Any, ...]]:
            return [tuple(r) for r in await conn.fetch(sql, *args)]

        journal = [
            {**{k: v for k, v in dict(r).items() if k not in ("validation", "error")},
             "validation": r["validation"] and json.loads(r["validation"]),
             "error": r["error"] and r["error"].partition(": ")[0]}
            for r in await conn.fetch(f"SELECT {JOURNAL} FROM meta.derivation_runs ORDER BY id")]
        return {
            "silver": await rows(f"SELECT {', '.join(SILVER_COLUMNS)} FROM silver.orders "
                                 f"ORDER BY id"),
            "gold": await rows(f"SELECT {', '.join(GOLD_COLUMNS)} FROM gold.daily_revenue "
                               f"ORDER BY date, sales_type, source_id NULLS FIRST"),
            "utm": await rows(f"SELECT {utm} FROM silver.order_utm u "
                              f"LEFT JOIN bronze.orders o ON o.id = u.order_id "
                              f"ORDER BY u.order_id"),
            "verdict log": await rows(
                f"SELECT order_id, rule_version, change_kind, {', '.join(VERDICT_COLUMNS)}, "
                f"row_hash FROM app.order_channel_verdicts ORDER BY id"),
            "journal": journal,
            "signal": await rows("SELECT requested, built, built_at >= $1 "
                                 "FROM meta.derivation_signal WHERE layer = 'warehouse'", since),
            "state rows": await rows(
                "SELECT table_name, failures_since_ok, last_error IS NULL, last_rows, "
                "last_ok_at >= $1, last_attempted_at >= $1 FROM meta.mirror_state "
                "WHERE table_name = ANY($2::text[]) ORDER BY table_name",
                since, list(STATE_ROWS)),
        }


def _same(python: Dict[str, Any], other: Dict[str, Any], who: str) -> None:
    for part, theirs in python.items():
        mine = other[part]
        assert len(mine) == len(theirs), (who, part, len(mine), len(theirs))
        different = [(a, b) for a, b in zip(theirs, mine) if a != b]
        assert not different, (f"{who}: {part}: {len(different)} of {len(theirs)} rows "
                               f"differ, first {different[0]}")


async def _owed(pool) -> datetime:
    """The bookkeeping a run has to settle: two marks owed, a mark dropped
    before the margin and a tail that failed. Returns when."""
    async with pool.acquire() as conn:
        await conn.execute("UPDATE meta.derivation_signal SET requested = 7, built = 5,"
                           " built_at = now() - interval '20 minutes' WHERE layer = 'warehouse'")
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = ANY($1::text[])",
                           list(STATE_ROWS))
        await conn.execute(
            "INSERT INTO meta.mirror_state (table_name, last_attempted_at, failures_since_ok,"
            " last_error) VALUES ('meta.derivation_signal', now() - interval '5 minutes', 2,"
            " 'a mark dropped'), ('meta.derivation_runs', now() - interval '20 minutes', 1,"
            " 'validation: x')")
        # One high water for every run compared: the seed's own is its clock.
        await conn.execute("UPDATE bronze.orders SET mirrored_at = '2026-01-01 00:00:00.000120Z'")
        return await conn.fetchval("SELECT now()")


async def _moved(pool, rows: List[Tuple[Any, ...]]) -> None:
    """New orders, comments changed, emptied and restored, and the signal."""
    new = [(r[0] + 5_000_000, *r[1:]) for r in build_orders(seed=SEED + 1, per_day=1)[:200]]
    fresh = _comments(SEED + 2, 400)
    changed = [r[0] for r in rows[:200]]
    async with pool.acquire() as conn:
        await conn.copy_records_to_table("orders", schema_name="bronze", columns=COLUMNS,
                                         records=new)
        await conn.execute(
            "UPDATE bronze.orders o SET manager_comment = c.comment"
            " FROM unnest($1::int[], $2::text[]) AS c(id, comment) WHERE o.id = c.id",
            [r[0] for r in new[:100]], fresh[:100])
        await conn.execute(
            "UPDATE bronze.orders o SET manager_comment = c.comment,"
            " updated_at = o.updated_at + interval '1 hour'"
            " FROM unnest($1::int[], $2::text[]) AS c(id, comment) WHERE o.id = c.id",
            changed[:150], fresh[100:250])
        await conn.execute("UPDATE bronze.orders SET manager_comment = '',"
                           " updated_at = updated_at + interval '1 hour'"
                           " WHERE id = ANY($1::int[])", changed[150:])
        await conn.execute("UPDATE bronze.orders SET mirrored_at = '2026-01-02 00:00:00Z'"
                           " WHERE id = ANY($1::int[])", changed + [r[0] for r in new])
        await conn.execute("UPDATE meta.derivation_signal SET requested = requested + 1,"
                           " requested_at = now() WHERE layer = 'warehouse'")


async def _two_runs(pool, first: str, second: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """The same store derived twice: what each run left."""
    rows = await _seed(pool)
    since = await _owed(pool)
    ran = await _derive(pool, first, "manual")
    assert ran["status"] == "success" and ran["validation_passed"] is True, ran
    one = await _state(pool, since)
    await _moved(pool, rows)
    ran = await _derive(pool, second, "signal")
    assert ran["status"] == "success" and ran["trigger"] == "signal", ran
    return one, await _state(pool, since)


@pytest.mark.asyncio
async def test_the_workers_run_leaves_what_pythons_leaves(stores):
    """Kills: a statement, an order of steps or a settled debt that is not
    Python's, on a first run, on the next, and across a switch either way."""
    pool = stores
    python = await _two_runs(pool, "python", "python")
    first, second = python
    assert len(first["silver"]) > 3000 and len(first["utm"]) > 1000, "the seed reached nothing"
    assert first["signal"] == [(7, 7, True)] and second["signal"] == [(8, 8, True)]
    # Both failures standing before the run are cleared by it.
    assert all(failures == 0 for _, failures, *_ in first["state rows"]), first["state rows"]
    assert {kind for _, _, kind, *_ in second["verdict log"]} == {"first", "change"}

    await _switch("rust")
    for pair in (("rust", "rust"), ("python", "rust"), ("rust", "python")):
        for theirs, mine, which in zip(python, await _two_runs(pool, *pair), ("first", "second")):
            _same(theirs, mine, f"{' then '.join(pair)}, {which} run")


@pytest.mark.asyncio
async def test_a_run_that_does_not_pass_its_validation_is_the_same_by_either(stores):
    """A row Silver's rebuild loses. The run settles the signal and journals
    the verdict, and heals no dropped mark: a rebuild that failed validation
    may not say what bronze holds."""
    pool = stores
    await _switch("rust")
    left = {}
    for by in ("python", "rust"):
        rows = await _seed(pool)
        since = await _owed(pool)
        async with pool.acquire() as conn:
            await conn.execute(
                "CREATE OR REPLACE FUNCTION app.k3_loses_a_row() RETURNS trigger LANGUAGE plpgsql "
                f"AS $$ BEGIN IF NEW.id = {rows[0][0]} THEN RETURN NULL; END IF; "
                "RETURN NEW; END $$")
            await conn.execute("CREATE TRIGGER k3_loses_a_row BEFORE INSERT ON silver.orders "
                               "FOR EACH ROW EXECUTE FUNCTION app.k3_loses_a_row()")
        try:
            ran = await _derive(pool, by, "manual")
        finally:
            async with pool.acquire() as conn:
                await conn.execute("DROP FUNCTION app.k3_loses_a_row() CASCADE")
        assert ran["status"] == "success" and ran["validation_passed"] is False, ran
        left[by] = await _state(pool, since)
    _same(left["python"], left["rust"], "rust")
    [run] = left["rust"]["journal"]
    assert run["validation"]["row_count_match"] is False
    assert left["rust"]["signal"] == [(7, 7, True)]
    dropped = {row[0]: row[1] for row in left["rust"]["state rows"]}
    assert dropped["meta.derivation_signal"] == 2 and dropped["meta.derivation_runs"] == 0


@asynccontextmanager
async def _gold_refused(pool) -> AsyncIterator[None]:
    async with pool.acquire() as conn:
        await conn.execute("ALTER TABLE gold.daily_revenue ADD CONSTRAINT k3_refuses "
                           "CHECK (date IS NULL) NOT VALID")
    try:
        yield
    finally:
        async with pool.acquire() as conn:
            await conn.execute("ALTER TABLE gold.daily_revenue DROP CONSTRAINT k3_refuses")


@pytest.mark.asyncio
async def test_a_run_that_fails_in_gold_is_stamped_and_journalled_as_pythons(stores):
    """The layer's own state row counts the failure, the journal names the
    stage, the debt stays owed, and the parse runs whatever the derivation
    did. The next run clears all of it."""
    pool = stores
    await _switch("rust")
    left = {}
    for by in ("python", "rust"):
        await _seed(pool)
        since = await _owed(pool)
        async with _gold_refused(pool):
            ran = (await _python(pool, "manual") if by == "python"
                   else await _rust("--force", expect=1))
        assert (ran["status"], ran["stage"]) == ("error", "gold.daily_revenue"), ran
        assert ran["order_utm"]["parsed"] > 1000, ran
        left[by] = await _state(pool, since)
    _same(left["python"], left["rust"], "rust")
    assert left["rust"]["signal"] == [(7, 5, False)]
    assert [run["error"] for run in left["rust"]["journal"]] == ["gold.daily_revenue"]
    failures = {row[0]: row[1] for row in left["rust"]["state rows"]}
    assert failures["gold.daily_revenue"] == 1 and failures["silver.orders"] == 0

    assert (await _rust())["trigger"] == "signal"
    healed = await _state(pool, since)
    assert healed["signal"] == [(7, 7, True)]
    assert all(row[1] == 0 for row in healed["state rows"]), healed["state rows"]


# ─── inert until switched ────────────────────────────────────────────────────

async def _fingerprint(pool) -> Dict[str, Any]:
    async with pool.acquire() as conn:
        found = {table: await conn.fetchval(
            f"SELECT md5(COALESCE(string_agg(t::text, ',' ORDER BY t::text), '')) FROM {table} t")
            for table in (*LIVE_TABLES, "meta.derivation_signal")}
        found["state"] = await conn.fetchval(
            "SELECT md5(COALESCE(string_agg(t::text, ',' ORDER BY table_name), '')) "
            "FROM meta.mirror_state t WHERE table_name = ANY($1::text[])", list(STATE_ROWS))
        return found


async def _privileges(conn) -> Dict[str, List[str]]:
    return {table: [p for p in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE")
                    if await conn.fetchval("SELECT has_table_privilege($1, $2, $3)",
                                           WORKER, table, p)]
            for table in (*LIVE_TABLES, "meta.derivation_signal", "meta.chain_watermarks")}


@pytest.mark.parametrize("value", [None, "python", "Rust", " rust", "rust "])
@pytest.mark.asyncio
async def test_nothing_live_moves_unless_the_row_says_exactly_rust(stores, value):
    """As merged there is no row: the job is Python's, whatever is owed, and
    the worker's login has not even the right to write. Kills: a live run made
    on anything but the switch."""
    pool = stores
    await _seed(pool)
    await _owed(pool)
    async with pool.acquire() as conn:
        await _raw_switch(conn, value)
        held = await _privileges(conn)
    assert all(set(held[table]) <= {"SELECT"} for table in LIVE_TABLES), held
    before = await _fingerprint(pool)
    assert await _rust("--force") == {
        "skipped": True, "reason": "executed_by_python", "executor": "python"}
    assert await _fingerprint(pool) == before


@pytest.mark.asyncio
async def test_the_switch_and_its_grants_are_one_transaction(stores, monkeypatch, capsys):
    """The command a person runs: the row and exactly the writes the live run
    makes, or neither. Refused where the two processes would not be held
    apart. Kills: a switch the worker has no right to act on, a right it does
    not need, a job left to two processes."""
    pool = stores
    async with pool.acquire() as conn:
        for name, value in ((heavy_lock.SWITCH_ENV, "off"), (job_lease.LEASES_ENV, "off")):
            with monkeypatch.context() as off:
                off.setenv(name, value)
                assert await _cli().run(["set", JOB, "rust"]) == 2
            assert name in capsys.readouterr().err
        with monkeypatch.context() as broken:
            broken.setattr(rust_derive_live, "LIVE_GRANTS",
                           (*rust_derive_live.LIVE_GRANTS, f"GRANT SELECT ON app.nothing TO {WORKER}"))
            with pytest.raises(asyncpg.UndefinedTableError):
                await _cli().run(["set", JOB, "rust"])
        assert await conn.fetchval(job_lease.READ_SWITCH_SQL, job_lease.switch_key(JOB)) is None
        assert (await _privileges(conn))["silver.orders"] == ["SELECT"]

        await _switch("rust")
        assert await conn.fetchval(job_lease.READ_SWITCH_SQL, job_lease.switch_key(JOB)) == "rust"
        assert await _privileges(conn) == {
            "silver.orders": ["SELECT", "INSERT", "DELETE"],
            "gold.daily_revenue": ["SELECT", "INSERT", "DELETE"],
            "silver.order_utm": ["SELECT", "INSERT", "UPDATE"],
            "app.order_channel_verdicts": ["SELECT", "INSERT"],
            "meta.derivation_runs": ["SELECT", "INSERT", "DELETE"],
            "meta.derivation_signal": ["SELECT", "UPDATE"],
            "meta.chain_watermarks": ["SELECT"],
        }


# ─── one process at a time ───────────────────────────────────────────────────

async def _runs(pool) -> int:
    async with pool.acquire() as conn:
        return await conn.fetchval("SELECT count(*) FROM meta.derivation_runs")


@pytest.mark.asyncio
async def test_a_run_stands_aside_for_webs_heavy_lock_and_for_the_lease(stores):
    """Neither is waited for: the answer comes at once, nothing is written,
    and nothing is left held. Kills: a run beside a writer of orders, whose
    rows its validation would count against it, and one beside Python's."""
    pool = stores
    await _switch("rust")
    await _seed(pool)
    await _owed(pool)
    before = await _fingerprint(pool)
    web = heavy_lock.HeavyJobLock()
    async with web:
        assert web.held_in_postgres
        started = time.monotonic()
        assert await _rust("--force") == {
            "skipped": True, "reason": "heavy_lock_held", "trigger": "manual"}
        assert time.monotonic() - started < 5
        async with _session() as other:    # the job's lease was given back
            assert await other.fetchval(job_lease.TRY_LOCK_SQL, job_lease.lease_key(JOB))
            held = await _rust("--force")
        assert (held["reason"], held["lease"]) == ("lease_held", JOB), held
    assert await _fingerprint(pool) == before
    assert (await _rust())["trigger"] == "signal"


@pytest.mark.asyncio
async def test_web_waits_for_a_run_in_flight_and_reads_what_it_left(stores):
    """The other direction: a writer of orders in web takes its turn after the
    run, never beside it. The run is held up at the parse, by the parse's key
    in another session's hands."""
    pool = stores
    await _switch("rust")
    await _seed(pool)
    await _owed(pool)
    async with _session() as other:
        await other.execute("SELECT pg_advisory_lock($1)", ADVISORY_LOCK_KEY)
        run = asyncio.create_task(_rust())
        while await _runs(pool) == 0:      # journalled: it is at the parse now
            await asyncio.sleep(0.05)
            assert not run.done()
        web = heavy_lock.HeavyJobLock()
        waiting = asyncio.create_task(web.acquire())
        lease = await _claimed(job_lease.JobLeases(DSN or ""))
        assert isinstance(lease, job_lease.NotRunHere) and lease.reason == job_lease.LEASE_HELD
        assert lease.detail["holder_application"] == "ks-rust-worker"
        await asyncio.sleep(1)
        assert not waiting.done(), "web took the heavy-job lock beside the worker's run"
        await other.execute("SELECT pg_advisory_unlock($1)", ADVISORY_LOCK_KEY)
        await asyncio.wait_for(waiting, 20)
        web.release()
    assert (await run)["order_utm"]["parsed"] > 1000


async def _claimed(leases: job_lease.JobLeases) -> job_lease.Claim:
    try:
        claim = await leases.claim_lease(JOB)
        if isinstance(claim, job_lease.Lease):
            await claim.release()
        return claim
    finally:
        leases.terminate()


# ─── the long-running worker beside web ──────────────────────────────────────

LANDING = "expense-types"
OWNER = "owner:bronze.expense_types"
_SESSIONS = "SELECT count(*) FROM pg_stat_activity WHERE usename = $1"
_WAITING_FOR = """
SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
WHERE l.locktype = 'advisory' AND NOT l.granted AND a.usename = $1
  AND ((l.classid::bigint << 32) | l.objid::bigint) = $2
"""


async def _watched(seen: Dict[str, int], stop: asyncio.Event) -> None:
    """The login's sessions, and its waits for web's heavy-job lock, looked at
    as fast as Postgres answers."""
    async with _session("k3-watch") as conn:
        while not stop.is_set():
            seen["sessions"] = max(seen["sessions"], await conn.fetchval(_SESSIONS, WORKER))
            seen["waits"] += await conn.fetchval(_WAITING_FOR, WORKER, heavy_lock.HEAVY_LOCK_KEY)
            seen["looks"] += 1


@pytest.mark.asyncio
async def test_a_batch_handed_over_under_the_heavy_lock_is_written_while_a_run_is_due(stores):
    """К2's hand-overs run inside web's hold of the heavy-job lock and wait
    there for this worker, so a worker that waited for the lock would face
    web's wait with its own. Here web holds it across the worker's derivation
    tick and past it, one batch after another, with a derivation owed all the
    while: every batch is answered, no run starts, and no session of the
    worker's ever queues for the lock. Let go, the run comes within seconds,
    not at the next minute. The job is handed to the worker while it runs, so
    the switch is read at the tick. The shadow runs beside, and through all of
    it the login never holds more than its four connections."""
    from core import k2_executor

    pool = stores
    await _seed(pool)
    await _owed(pool)
    async with pool.acquire() as conn:
        limit = await conn.fetchval("SELECT rolconnlimit FROM pg_roles WHERE rolname = $1", WORKER)
        await conn.execute(job_lease.WRITE_SWITCH_SQL, k2_executor.switch_key(LANDING), "rust")
        await conn.execute("INSERT INTO meta.chain_watermarks (key, value, updated_at) VALUES "
                           "($1, '2001-01-01T00:00:00+00:00', now()) ON CONFLICT DO NOTHING", OWNER)
    assert limit == 4
    seen, stop = {"sessions": 0, "waits": 0, "looks": 0}, asyncio.Event()
    watching = asyncio.create_task(_watched(seen, stop))
    started = time.monotonic()
    worker = subprocess.Popen([WORKER_BIN or "", "run"], stderr=subprocess.PIPE, text=True,
                              env=_worker_env(KS_WORKER_SHADOW="derive", KS_PG_POOL_MAX="2"))
    web, slowest, batches = heavy_lock.HeavyJobLock(), 0.0, 0
    try:
        # Its first derivation tick comes a minute after its start.
        await asyncio.sleep(50 - (time.monotonic() - started))
        assert await _runs(pool) == 0
        await _switch("rust")
        async with web:
            while time.monotonic() - started < 72:
                batches += 1
                asked = time.monotonic()
                answer = await asyncio.wait_for(k2_executor.hand_over(
                    LANDING, [{"id": batches, "name": f"n{batches}", "alias": f"a{batches}"}]), 20)
                slowest = max(slowest, time.monotonic() - asked)
                assert answer.get("expense_types") == 1, answer
            assert await _runs(pool) == 0, "a derivation ran beside web's heavy job"
        released = time.monotonic()
        while await _runs(pool) == 0 and time.monotonic() - released < 30:
            await asyncio.sleep(0.1)
        waited = time.monotonic() - released
        while time.monotonic() - released < 8:     # the shadow and a batch beside
            await k2_executor.hand_over(LANDING, [{"id": 1, "name": "again", "alias": "a"}])
    finally:
        worker.terminate()
        _, said = worker.communicate(timeout=30)
        stop.set()
        await watching
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = ANY($1::text[])",
                               [k2_executor.switch_key(LANDING), OWNER])
            await conn.execute("DELETE FROM meta.k2_journal WHERE live")
            await conn.execute("DELETE FROM bronze.expense_types")
            await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1",
                               k2_executor.STATE)
    print(f"{batches} batches, slowest {slowest:.2f} s, run {waited:.2f} s after the release, "
          f"{seen}")
    assert batches > 10 and slowest < 10, (batches, slowest)
    # Five seconds and the run itself; the next minute's tick would be 48 off.
    assert waited < 20, f"the run came {waited:.1f} s after web let go"
    assert seen["waits"] == 0 and seen["looks"] > 1000, seen
    assert 3 <= seen["sessions"] <= limit, seen
    assert "too many connections" not in said and "panicked" not in said, said[-3000:]
    async with pool.acquire() as conn:
        [run] = await conn.fetch("SELECT trigger, error, validation_passed "
                                 "FROM meta.derivation_runs")
    assert dict(run) == {"trigger": "signal", "error": None, "validation_passed": True}


@pytest.mark.asyncio
async def test_the_integrity_twins_looking_inside_a_run_find_what_they_find_after_it(stores):
    """In web a run and the twins keep each other out (`PG_LAYER_LOCK`), and
    the worker's run is out of that lock's reach. Here they look between its
    Silver's commit and its Gold's, over rows that had just moved. Kills: a
    page about Silver that only the moment of the look makes."""
    from core import pg_warehouse_dq as twins

    async def found() -> set:
        issues = twins.check_pg_warehouse(await twins.read_facts(pool=pool))
        return {i.check_name for i in issues}

    pool = stores
    await _switch("rust")
    rows = await _seed(pool)
    await _owed(pool)
    await _rust()
    await _moved(pool, rows)
    stamp = "SELECT last_ok_at FROM meta.mirror_state WHERE table_name = 'silver.orders'"
    stale = {"pg_silver_missing_rows", "pg_silver_row_values"}
    async with _session() as other:
        assert stale <= await found(), "nothing to be mistaken about"
        rebuilt = await other.fetchval(stamp)
        async with other.transaction():
            await other.execute("LOCK TABLE gold.daily_revenue IN EXCLUSIVE MODE")
            run = asyncio.create_task(_rust())
            while await pool.fetchval(stamp) == rebuilt:
                await asyncio.sleep(0.02)
                assert not run.done()
            inside, journalled = await found(), await _runs(pool)
    assert (await run)["status"] == "success" and journalled == 1
    assert not inside & {*stale, "pg_signal_missed"}
    assert inside == await found()


# ─── the doors that stay Python's ────────────────────────────────────────────

async def _queued(conn, waiters: int) -> None:
    """Until `waiters` sessions queue for the parse's key."""
    for _ in range(400):
        if await conn.fetchval(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                "AND ((classid::bigint << 32) | objid::bigint) = $1", ADVISORY_LOCK_KEY) >= waiters:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"{waiters} sessions never queued for the parse's key")


@pytest.mark.asyncio
async def test_a_reclassify_beside_the_workers_run_is_logged_as_a_reclassify(stores):
    """`POST /api/traffic/reclassify` stays Python's. The log must say which
    verdicts a reclassify moved, and the worker's capture, let in between the
    reclassify's commit and its own capture, would log them as `change`. Set
    up so that it would be: the door asks for the key first, the worker's
    parse second, its capture next."""
    from core import pg_utm_parse

    pool = stores
    await _switch("rust")
    await _seed(pool)
    await _owed(pool)
    await _rust()
    async with pool.acquire() as conn:
        # Verdicts of earlier rules, table and log alike: what a reclassify moves.
        moved = [r["order_id"] for r in await conn.fetch(
            "UPDATE silver.order_utm SET platform = 'earlier' WHERE order_id IN "
            "(SELECT order_id FROM silver.order_utm ORDER BY order_id LIMIT 50) "
            "RETURNING order_id")]
        await conn.execute("UPDATE app.order_channel_verdicts SET platform = 'earlier' "
                           "WHERE order_id = ANY($1::int[])", moved)
        await conn.execute(f"UPDATE app.order_channel_verdicts v SET row_hash = "
                           f"{verdict_hash_sql('v')} WHERE order_id = ANY($1::int[])", moved)
        logged = await conn.fetchval("SELECT max(id) FROM app.order_channel_verdicts")
    async with _session() as other:
        await other.execute("SELECT pg_advisory_lock($1)", ADVISORY_LOCK_KEY)
        door = asyncio.create_task(pg_utm_parse.reparse_router(full=True))
        await _queued(other, 1)
        run = asyncio.create_task(_rust("--force"))
        await _queued(other, 2)
        await other.execute("SELECT pg_advisory_unlock($1)", ADVISORY_LOCK_KEY)
        parsed, ran = await asyncio.wait_for(door, 60), await asyncio.wait_for(run, 60)
    assert parsed.get("verdicts_logged") is True, parsed
    assert ran["order_utm"]["parsed"] == 0, ran
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT order_id, change_kind, rule_version FROM "
                                "app.order_channel_verdicts WHERE id > $1 ORDER BY order_id", logged)
    assert [tuple(r) for r in rows] == [
        (order_id, "reclassify", RULE_VERSION) for order_id in sorted(moved)]


@pytest.mark.asyncio
async def test_a_manager_reclassified_in_web_reaches_silver_by_the_workers_run(stores):
    """`POST /api/managers/{id}/retail-status` raises the signal in its own
    transaction and runs nothing: the worker's next tick is what rebuilds."""
    from core import pg_managers_write
    from core.duckdb_constants import RETAIL_MANAGER_IDS

    pool = stores
    manager = RETAIL_MANAGER_IDS[0]
    await _switch("rust")
    await _seed(pool)
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM app.manager_classifications WHERE manager_id = $1", manager)
        await conn.execute(
            "INSERT INTO bronze.managers (id, name, is_retail) VALUES ($1, 'm', TRUE) "
            "ON CONFLICT (id) DO UPDATE SET is_retail = TRUE", manager)
    await _rust("--force")
    counted = ("SELECT count(*) FROM silver.orders WHERE manager_id = $1 AND sales_type = $2 "
               "AND source_id NOT IN (5, 7)")
    async with pool.acquire() as conn:
        retail = await conn.fetchval(counted, manager, "retail")
        assert retail > 10 and await conn.fetchval(counted, manager, "internal") == 0
    assert await _rust() == {"skipped": True, "reason": "nothing owed"}
    try:
        await pg_managers_write.set_manager_retail_status(
            manager, False, date(2020, 1, 1), None, None, set_at=datetime.now(timezone.utc))
        assert (await _rust())["trigger"] == "signal"
        async with pool.acquire() as conn:
            assert await conn.fetchval(counted, manager, "internal") == retail
    finally:
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM app.manager_classifications WHERE manager_id = $1",
                               manager)
            await conn.execute("DELETE FROM bronze.managers WHERE id = $1", manager)
            await conn.execute("DELETE FROM meta.chain_watermarks WHERE key LIKE 'owner:%'")


@pytest.mark.asyncio
async def test_a_comment_restored_in_web_is_parsed_by_whoever_comes_first(stores):
    """`POST /api/traffic/backfill-utm`: the restore writes orders under the
    heavy-job lock, so no run of the worker's is beside it, and marks the
    signal; its re-parse and `POST /api/traffic/refresh` are the incremental
    one. Python's parse and the worker's then leave one verdict and one row
    of the log, whichever was first."""
    from core import pg_orders_write, pg_utm_parse

    pool = stores
    rows = await _seed(pool)
    await _switch("rust")
    await _rust("--force")
    bare = [r[0] for r in rows[-4:]]
    try:
        for restored, parse_first in ((bare[:2], "python"), (bare[2:], "rust")):
            async with heavy_lock.HeavyJobLock():
                assert await pg_orders_write.restore_manager_comments(
                    {i: "UTM: utm_source: fbads; utm_medium: cpc; utm_campaign: x"
                     for i in restored}) == restored
                assert (await _rust("--force"))["reason"] == "heavy_lock_held"
            steps = [pg_utm_parse.reparse_router(), _rust()]
            for step in (steps if parse_first == "python" else reversed(steps)):
                await step
            async with pool.acquire() as conn:
                assert [tuple(r) for r in await conn.fetch(
                    "SELECT v.order_id, v.change_kind, v.utm_campaign, u.utm_campaign "
                    "FROM app.order_channel_verdicts v JOIN silver.order_utm u USING (order_id) "
                    "WHERE v.order_id = ANY($1::int[]) ORDER BY 1", restored)] == [
                    (i, "first", "x", "x") for i in restored], parse_first
    finally:
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM meta.chain_watermarks WHERE key LIKE 'owner:%'")


# ─── what web says about the worker's runs ───────────────────────────────────

@pytest.mark.asyncio
async def test_web_raises_the_pages_the_workers_run_owes(stores):
    """The worker has no Telegram: web's tick, which skips the job, reads the
    journal and pages under the keys Python's own run raises, once a row, and
    resolves them on the next good run. A run Python made before the switch is
    not said again."""
    from core import alerting
    from core.scheduler import BackgroundScheduler

    pool = stores
    await _seed(pool)
    await _owed(pool)
    async with _gold_refused(pool):
        await _python(pool, "manual")
    raised, resolved = alerting.raise_alert, alerting.resolve_group
    raised.reset_mock(), resolved.reset_mock()
    await _switch("rust")
    web, memory = BackgroundScheduler(), rust_derive_live.Watch()
    await rust_derive_live.watch(web, memory)
    assert not raised.await_args_list and not resolved.await_args_list

    async with _gold_refused(pool):
        await _rust("--force", expect=1)
    await rust_derive_live.watch(web, memory)
    await rust_derive_live.watch(web, memory)
    [page] = raised.await_args_list
    assert page.kwargs["conditions"] == ["warehouse_pg:derive_failed"]
    assert page.kwargs["group"] == "warehouse_pg"
    assert "failed at gold.daily_revenue in the Rust worker" in page.args[0]
    assert "k3_refuses" in page.args[0] and rust_derive_live.FORCE in page.args[0]

    await _rust()
    await rust_derive_live.watch(web, memory)
    [cleared] = resolved.await_args_list
    assert (cleared.args, cleared.kwargs) == (("warehouse_pg",), {"still_firing": []})
    assert len(raised.await_args_list) == 1


@pytest.mark.asyncio
async def test_the_night_decides_the_workers_verdicts_again(stores, monkeypatch):
    """Both sides of the shadow's comparison are the worker's now, so it says
    nothing: the night compares what the worker stored with Python's parser,
    and its labels with this code's rules, whether or not a shadow is listed.
    Kills: a parser or a label that drifts with nobody looking, and a page or
    a failed night while the job is the worker's."""
    from core import pg_silver, rust_k3_shadow as night

    pool = stores
    monkeypatch.setattr(pg_silver, "RULE_LOADED_AT",
                        datetime.now(timezone.utc) - timedelta(hours=1))
    journal = AsyncMock(return_value=11)
    await _seed(pool)
    await _python(pool, "manual")
    async with pool.acquire() as conn:
        # Stored before the switch, so not the worker's to answer for; an
        # order the worker's run will not parse again.
        await conn.execute("UPDATE silver.order_utm SET platform = 'earlier', mirrored_at = now() "
                           "WHERE order_id = (SELECT max(order_id) FROM silver.order_utm)")
    await _switch("rust")
    await _moved(pool, build_orders(seed=SEED, per_day=3))
    ran = await _rust()
    with patch("core.dq_journal.journal_run", new=journal), \
            patch.object(night, "judge", new=AsyncMock(side_effect=AssertionError("compared"))), \
            patch.object(night, "_previous_run", new=AsyncMock(return_value=None)):
        for listed in ("derive", ""):
            monkeypatch.setenv("KS_WORKER_SHADOW", listed)
            assert await night.journals_nightly() is True
            assert await night.run_nightly() == {
                "run_id": 11, "live": True, "decided_again": ran["order_utm"]["parsed"],
                "findings": []}
        kwargs = journal.await_args.kwargs
        assert kwargs["layer"] == night.LAYER and kwargs["error_message"] is None

        async with pool.acquire() as conn:
            wrong = await conn.fetchval("UPDATE silver.order_utm SET utm_campaign = 'invented', "
                                        "platform = 'invented' WHERE order_id = (SELECT max(order_id)"
                                        " FROM silver.order_utm) RETURNING order_id")
            await conn.execute("UPDATE app.order_channel_verdicts SET rule_version = 'r0' "
                               "WHERE id = (SELECT max(id) FROM app.order_channel_verdicts)")
        assert (await night.run_nightly())["findings"] == [night.LIVE_DIFFERS] * 2
    [verdicts, labels] = journal.await_args.kwargs["issues"]
    assert (verdicts.table_name, verdicts.count, verdicts.sample_ids) == (
        "silver.order_utm", 1, (wrong,))
    assert "platform, utm_campaign" in verdicts.description
    assert (labels.table_name, labels.count) == ("app.order_channel_verdicts", 1)
    assert "r0" in labels.description and RULE_VERSION in labels.description
    assert {i.severity.name for i in (verdicts, labels)} == {"WARN"}

    # And back: the comparison is asked for again only while a shadow is listed.
    await _switch("python")
    monkeypatch.setenv("KS_WORKER_SHADOW", "")
    assert await night.journals_nightly() is False
    assert "does not list derive" in (await night.run_nightly())["skipped"]


@pytest.mark.asyncio
async def test_back_to_python_the_next_tick_is_pythons_and_nothing_is_moved(stores):
    """The rollback is the command alone: the worker stands aside and Python's
    own tick, through the wrapper every scheduled run goes through, derives
    from where the worker left the signal and the journal."""
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.interval import IntervalTrigger

    from core.scheduler import SCHEDULER_TIMEZONE, BackgroundScheduler

    pool = stores
    await _seed(pool)
    await _owed(pool)
    web = BackgroundScheduler()
    web._scheduler = AsyncIOScheduler(timezone=SCHEDULER_TIMEZONE)
    web._leases = job_lease.JobLeases(DSN or "")
    web._add_job(job_id=JOB, name=JOB, description=JOB, func=web._run_pg_derivation,
                 trigger=IntervalTrigger(minutes=1))
    tick = web._scheduler.get_job(JOB).func
    try:
        await _switch("rust")
        with patch.object(rust_derive_live, "watch", new=AsyncMock()) as watched:
            skipped = await tick()
        assert skipped.as_result() == {
            "skipped": True, "reason": job_lease.EXECUTED_BY_RUST, "executor": "rust",
            "remembered": False}
        watched.assert_awaited_once()
        assert await _runs(pool) == 0
        assert (await _rust())["trigger"] == "signal"

        await _switch("python")
        assert (await _rust("--force"))["reason"] == "executed_by_python"
        async with pool.acquire() as conn:
            await conn.execute("UPDATE meta.derivation_signal SET requested = requested + 1 "
                               "WHERE layer = 'warehouse'")
        with patch.object(rust_derive_live, "watch", new=AsyncMock()) as watched:
            ran = await tick()
        watched.assert_not_awaited()
        assert (ran["status"], ran["trigger"], ran["requested_seen"]) == ("success", "signal", 8)
        async with pool.acquire() as conn:
            assert await conn.fetch("SELECT 1 FROM meta.derivation_signal WHERE requested = built")
            assert [r["trigger"] for r in await conn.fetch(
                "SELECT trigger FROM meta.derivation_runs ORDER BY id")] == ["signal", "signal"]
    finally:
        web._leases.terminate()


def test_the_worker_never_waits_for_the_heavy_lock():
    """The blocking form is in no source of the worker's: it could only be a
    wait for web. The parse's own key is waited for, bounded, in a transaction."""
    for crate in ("ks-core", "ks-worker"):
        for path in (ROOT / "rust/crates" / crate / "src").rglob("*.rs"):
            code = re.sub(r"(^|\s)//[^\n]*", r"\1", path.read_text())
            assert not re.search(r"\bpg_advisory_lock(_shared)?\(", code), path
