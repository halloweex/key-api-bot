"""The `pg_warehouse_derive` job, Python's and the Rust worker's shadow, on
one Postgres, tolerance zero (К3 steps 1 and 3, the plan's revision 4).

Python runs the job itself (`BackgroundScheduler._derive_pg_layers`) into
the live tables; `ks-worker derive --target shadow` runs the same job into
the `_rust` tables beside them, as the worker's own login, with revision
0049's tables and grants (`SHADOW_DDL`, `SHADOW_GRANTS`). Then each pair
must agree row for row:

* Silver and Gold, every column, both of Gold's grains;
* the journal's last row: trigger, the signal it saw, the counts, the
  verdict and the whole validation document (as jsonb, the clocks apart);
* the state rows' counts, the shadow's `rust_shadow.*` beside the live ones;
* `silver.order_utm`, every column but the bookkeeping `mirrored_at`;
* and the night's judge (`core/rust_k3_shadow.py`) over all of it, the
  verdict log's latest rows included, finds them comparable and equal.

Twice: on a fresh seed, and after new orders, changed and emptied comments
and a raised signal, which the incremental parse and the shadow's decision
must both follow. The worker's seed copies the live UTM table and verdict
log before its first parse, verdicts from earlier rules included, and the
judge finds a difference planted in the shadow. And the shadow decides as
the job does (nothing owed, the floor) and never touches a live table or
the live signal.

The seed is synthetic: `tests/rust_pilot_fixture.build_orders`' orders
(both clock changes, every source and manager kind, returns), the comments
of the UTM contract's edges and draw. Runs where CI's `k3` job starts it.
"""
from __future__ import annotations

import json
import os
import subprocess
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from tests import migration_replay
from tests.rust_k3_derive_contract import SEED_STATE_ROW, SHADOW_STATE_PREFIX, SHADOW_TABLES
from tests.rust_k3_utm_contract import EDGE_COMMENTS, random_comments
from tests.rust_pilot_fixture import COLUMNS, build_orders

DSN = os.getenv("KS_PG_DSN")
WORKER_BIN = os.getenv("KS_RUST_WORKER_BIN")
WORKER = "ks_rust_worker"
# Two markers, as the K2 harnesses have: CI's suite has a Postgres and no
# worker, so the worker's skip must not name Postgres.
needs_worker = pytest.mark.skipif(
    not WORKER_BIN, reason="needs the Rust worker (KS_RUST_WORKER_BIN): CI's k3 job runs it")
needs_store = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL (KS_PG_DSN)")
pytestmark = [needs_worker, needs_store]

# Revision 0049's own statements: the shadows and the worker's grants, run
# again here because CI makes the worker's login after the migrations.
REVISION = migration_replay.load(migration_replay.VERSIONS / "0049_k3_shadow.py")
SHADOW_DDL = REVISION.SHADOW_DDL
# And 0042's grant of the revision the worker checks before every run
# (`k2_live::revision_differs`), which production's login has held since
# 0042: CI makes the login after every migration has run.
SHADOW_GRANTS = (*REVISION.SHADOW_GRANTS, *(
    grant for grant in migration_replay.load(
        migration_replay.VERSIONS / "0042_k2_live.py").LIVE_GRANTS
    if " ON meta.alembic_version " in grant))
LIVE_STATE_ROWS = ("silver.orders", "gold.daily_revenue", "silver.order_utm")
CLEARED = ("silver.order_utm", "silver.orders", "app.order_channel_verdicts",
           "gold.daily_revenue", "meta.derivation_runs", *SHADOW_TABLES.values(),
           "bronze.orders")
SEED = 20261211


@pytest_asyncio.fixture
async def stores():
    """A Postgres with the shadows and their grants, and Python's job pointed
    at it."""
    pool = await asyncpg.create_pool(DSN, min_size=1, max_size=4)
    async with pool.acquire() as conn:
        for ddl in SHADOW_DDL:
            await conn.execute(ddl)
        if await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
            for grant in SHADOW_GRANTS:
                await conn.execute(grant)
    with patch("core.pg.get_pool", new=AsyncMock(return_value=pool)), \
            patch("core.pg.require_revision", new=AsyncMock()), \
            patch("core.alerting.resolve_group", new=AsyncMock()), \
            patch("core.alerting.raise_alert", new=AsyncMock()) as alert:
        yield pool
        assert not alert.await_args_list, "Python's job raised an alert"
    await pool.close()


def _comments(seed: int, count: int) -> List[str]:
    return [c for c in (*EDGE_COMMENTS, *random_comments(seed, count)) if c]


async def _seed(pool) -> List[Tuple[Any, ...]]:
    rows = build_orders(seed=SEED, per_day=3)
    comments = _comments(SEED, 1200)
    async with pool.acquire() as conn:
        for table in CLEARED:
            await conn.execute(f"DELETE FROM {table}")
        # Never seeded: the worker's next run copies the live tables first.
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name = $1",
                           SEED_STATE_ROW)
        await conn.copy_records_to_table(
            "orders", schema_name="bronze", columns=COLUMNS, records=rows)
        await conn.execute(
            "UPDATE bronze.orders o SET manager_comment = c.comment"
            " FROM unnest($1::int[], $2::text[]) AS c(id, comment) WHERE o.id = c.id",
            [r[0] for r in rows[:len(comments)]], comments)
    return rows


async def _python(pool, trigger: str) -> Dict[str, Any]:
    from core.scheduler import BackgroundScheduler

    job = BackgroundScheduler.__new__(BackgroundScheduler)
    result = await job._derive_pg_layers(pool, trigger)
    assert result.get("status") == "success", result
    assert "error" not in result["order_utm"], result
    return result


def _rust(*flags: str, floor_s: Optional[int] = None) -> Dict[str, Any]:
    env = dict(os.environ)
    env["KS_PG_DSN"] = os.environ.get("KS_K3_WORKER_PG_DSN") or os.environ["KS_PG_DSN"]
    if floor_s is not None:
        env["KS_PG_SILVER_INTERVAL_S"] = str(floor_s)
    done = subprocess.run([WORKER_BIN or "", "derive", "--target", "shadow", *flags],
                          capture_output=True, text=True, timeout=300, env=env)
    assert done.stdout.strip(), done.stderr[-4000:]
    answer = json.loads(done.stdout)
    assert done.returncode == 0, (answer, done.stderr[-4000:])
    return answer


async def _differ(conn, live: str, shadow: str, columns) -> Tuple[int, int, int]:
    cols = ", ".join(columns)
    only = "SELECT count(*) FROM (SELECT {c} FROM {a} EXCEPT ALL SELECT {c} FROM {b}) d"
    return (await conn.fetchval(only.format(c=cols, a=live, b=shadow)),
            await conn.fetchval(only.format(c=cols, a=shadow, b=live)),
            await conn.fetchval(f"SELECT count(*) FROM {live}"))


JOURNAL = ("layer, trigger, requested_seen, silver_rows, gold_rows, gold_cells, "
           "profile_rows, validation_passed, validation::text AS validation, error")


async def _judged_equal() -> None:
    """The night's judge, now: everything comparable, and nothing differs."""
    from core import rust_k3_shadow

    night = await rust_k3_shadow.judge(wait_s=0, poll_s=0)
    assert night.unwatched == [] and night.failing == [], (night.unwatched, night.failing)
    assert night.compared == [p.name for p in rust_k3_shadow.pairs(captures=True)]
    assert not night.differs, night.differences
    assert all(d.rows_live > 0 for d in night.differences), night.differences


async def _same_everywhere(pool) -> None:
    from core.pg_gold import GOLD_COLUMNS
    from core.pg_silver import SILVER_COLUMNS
    from core.pg_utm_parse import UTM_COLUMNS

    async with pool.acquire() as conn:
        for live, columns in (("silver.orders", SILVER_COLUMNS),
                              ("gold.daily_revenue", GOLD_COLUMNS),
                              ("silver.order_utm", UTM_COLUMNS)):
            only_live, only_shadow, rows = await _differ(
                conn, live, SHADOW_TABLES[live], columns)
            assert rows > 0, f"{live} is empty: the seed reached nothing"
            assert (only_live, only_shadow) == (0, 0), (
                f"{live}: {only_live} rows only Python's, {only_shadow} only Rust's of {rows}")
        python = await conn.fetchrow(
            f"SELECT {JOURNAL} FROM meta.derivation_runs ORDER BY id DESC LIMIT 1")
        rust = await conn.fetchrow(
            f"SELECT {JOURNAL} FROM meta.derivation_runs_rust ORDER BY id DESC LIMIT 1")
        assert python is not None and rust is not None
        assert python["validation_passed"] is True, python["validation"]
        same_document = await conn.fetchval(
            "SELECT (SELECT validation FROM meta.derivation_runs ORDER BY id DESC LIMIT 1)"
            " = (SELECT validation FROM meta.derivation_runs_rust ORDER BY id DESC LIMIT 1)")
        assert same_document, (python["validation"], rust["validation"])
        assert {**dict(python), "validation": None} == {**dict(rust), "validation": None}
        for live in LIVE_STATE_ROWS:
            states = await conn.fetch(
                "SELECT table_name, last_rows, failures_since_ok FROM meta.mirror_state"
                " WHERE table_name = ANY($1::text[]) ORDER BY table_name",
                [live, SHADOW_STATE_PREFIX + live])
            assert len(states) == 2, states
            assert states[0]["last_rows"] == states[1]["last_rows"], states
            assert [s["failures_since_ok"] for s in states] == [0, 0], states


@pytest.mark.asyncio
async def test_python_and_rust_derive_the_same_tables(stores):
    pool = stores
    rows = await _seed(pool)

    # The worker first: its seed copies the live tables while they are still
    # empty, so both sides parse and capture every comment.
    answer = _rust("--force")
    assert answer["status"] == "success" and answer["trigger"] == "manual", answer
    assert answer["validation_passed"] is True, answer
    assert answer["seed"] == {"order_utm": 0, "order_channel_verdicts": 0}, answer
    assert answer["order_utm"]["parsed"] > 1000, answer
    assert answer["order_channel_verdicts"]["appended"] > 1000, answer
    await _python(pool, "manual")
    await _same_everywhere(pool)
    await _judged_equal()

    # New orders, changed and emptied comments, and a raised signal.
    new = [(r[0] + 5_000_000, *r[1:]) for r in build_orders(seed=SEED + 1, per_day=1)[:400]]
    changed = [r[0] for r in rows[:300]]
    async with pool.acquire() as conn:
        await conn.copy_records_to_table(
            "orders", schema_name="bronze", columns=COLUMNS, records=new)
        fresh = _comments(SEED + 2, 600)
        await conn.execute(
            "UPDATE bronze.orders o SET manager_comment = c.comment"
            " FROM unnest($1::int[], $2::text[]) AS c(id, comment) WHERE o.id = c.id",
            [r[0] for r in new[:200]], fresh[:200])
        await conn.execute(
            "UPDATE bronze.orders o SET manager_comment = c.comment,"
            " updated_at = o.updated_at + interval '1 hour'"
            " FROM unnest($1::int[], $2::text[]) AS c(id, comment) WHERE o.id = c.id",
            changed[:250], fresh[200:450])
        await conn.execute(
            "UPDATE bronze.orders SET manager_comment = '',"
            " updated_at = updated_at + interval '1 hour' WHERE id = ANY($1::int[])",
            changed[250:])
        await conn.execute(
            "UPDATE meta.derivation_signal SET requested = requested + 1,"
            " requested_at = now() WHERE layer = 'warehouse'")

    python = await _python(pool, "signal")
    answer = _rust(floor_s=0)
    assert answer["trigger"] == "signal" and "seed" not in answer, answer
    assert answer["order_utm"]["parsed"] == python["order_utm"]["parsed"], (answer, python)
    assert answer["order_channel_verdicts"]["appended"] > 0, answer
    await _same_everywhere(pool)
    await _judged_equal()


@pytest.mark.asyncio
async def test_the_seed_keeps_what_the_live_table_keeps(stores):
    """A verdict the live table keeps from earlier rules — its order never
    re-parsed — is kept in the shadow: the seed copies it, and the shadow's
    incremental parse leaves it as Python's does. Then a difference planted
    in the shadow is found, with its keys."""
    from core import rust_k3_shadow
    from core.pg_utm_parse import verdict_hash_sql

    pool = stores
    await _seed(pool)
    await _python(pool, "manual")
    async with pool.acquire() as conn:
        kept = [r["order_id"] for r in await conn.fetch(
            "SELECT order_id FROM silver.order_utm ORDER BY order_id LIMIT 5")]
        await conn.execute("UPDATE silver.order_utm SET platform = 'earlier'"
                           " WHERE order_id = ANY($1::int[])", kept)
        await conn.execute("UPDATE app.order_channel_verdicts SET platform = 'earlier'"
                           " WHERE order_id = ANY($1::int[])", kept)
        await conn.execute(f"UPDATE app.order_channel_verdicts v"
                           f" SET row_hash = {verdict_hash_sql('v')}"
                           f" WHERE order_id = ANY($1::int[])", kept)
    answer = _rust("--force")
    assert answer["seed"]["order_utm"] > 1000, answer
    assert answer["order_utm"]["parsed"] == 0, answer
    assert answer["order_channel_verdicts"] == {"appended": 0}, answer
    await _judged_equal()

    async with pool.acquire() as conn:
        planted = await conn.fetchval("SELECT min(id) FROM silver.orders_rust")
        await conn.execute("UPDATE silver.orders_rust SET grand_total = grand_total + 1"
                           " WHERE id = $1", planted)
        await conn.execute("UPDATE silver.order_utm_rust SET platform = 'planted'"
                           " WHERE order_id = $1", kept[0])
    night = await rust_k3_shadow.judge(wait_s=0, poll_s=0)
    found = {d.table: (d.only_live, d.only_shadow, d.sample)
             for d in night.differences if d.differs}
    assert found == {"silver.orders": (1, 1, (planted,)),
                     "silver.order_utm": (1, 1, (kept[0],))}, found
    issues = rust_k3_shadow.findings(night)
    assert {i.check_name for i in issues} == {rust_k3_shadow.DIFFERS}


async def _fingerprint(pool) -> Dict[str, Any]:
    async with pool.acquire() as conn:
        return {table: await conn.fetchval(
            f"SELECT md5(COALESCE(string_agg(t::text, ',' ORDER BY t::text), '')) FROM {table} t")
            for table in ("silver.orders", "gold.daily_revenue", "silver.order_utm",
                          "app.order_channel_verdicts", "meta.derivation_runs",
                          "meta.derivation_signal")}


@pytest.mark.asyncio
async def test_the_shadow_decides_as_the_job_and_touches_nothing_live(stores):
    pool = stores
    await _seed(pool)
    await _python(pool, "manual")

    before = await _fingerprint(pool)
    assert _rust("--force")["status"] == "success"
    assert await _fingerprint(pool) == before, "the shadow touched a live table"

    # Nothing owed: the shadow saw the signal as it stands, and just built.
    assert _rust(floor_s=0) == {"skipped": True, "reason": "nothing owed"}
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE meta.derivation_signal SET requested = requested + 1 WHERE layer = 'warehouse'")
    # Owed, and inside the floor of its own last attempt.
    assert _rust(floor_s=600) == {"skipped": True, "reason": "floor"}
    assert _rust(floor_s=0)["trigger"] == "signal"
