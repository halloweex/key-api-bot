"""К1's harness: the Rust worker's ship of ClickHouse's copy, on a real
Postgres and a real ClickHouse, held to what Python's did (plan, revision 4).

Until К1's last step both ran here over the same data and were compared
statement by statement. Python's was recorded over this very fixture before it
was deleted (`tests/helpers/k1_golden.py`), and every run is held to that
record four ways, tolerance zero:

1. every statement sent to ClickHouse, in order: its text, how many rows it
   carried and their digest;
2. what ClickHouse holds afterwards, table for table, as ClickHouse prints it;
3. the state rows: rows shipped, failures counted, an error or none;
4. the answer, in Python's keys.

Then the copy is judged as production judges it: at night, against Postgres'
Silver and Gold (`core/ch_rust_shadow.py`), and its archive in the morning
(`core/ch_history.py`). And the worker's own loop runs, restarted over an old
copy and over a fresh one.

Runs where `rust/harness/k1-ch-sync.sh` starts it, and in CI's `k1` job: a
throwaway Postgres 17.2 (`postgres/initdb`, `alembic upgrade head`),
ClickHouse 24.8, the worker built from `rust/`, its two logins made by the
files production's were. It empties the tables it uses. With `KS_K1_REPORT`
set it appends what it measured, one JSON object a line.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, Iterator, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
import pytest_asyncio

from core import ch_rust_shadow as judge
from tests import rust_k1_fixture as fixture
from tests.helpers import k1_golden

# Two markers, not one: CI's suite has a Postgres and no ClickHouse, so the
# store's skip must say "needs a live PostgreSQL" (the CI step that refuses
# store skips reads that phrase) and the other must not name Postgres at all.
pytestmark = [
    pytest.mark.skipif(not os.getenv("KS_PG_DSN"), reason="needs a live PostgreSQL (KS_PG_DSN)"),
    pytest.mark.skipif(
        not all(os.getenv(v) for v in ("KS_CH_URL", "KS_RUST_WORKER_BIN")),
        reason="needs a throwaway ClickHouse and the Rust worker (KS_RUST_WORKER_BIN): "
               "rust/harness/k1-ch-sync.sh runs it",
    ),
]

ORDER_BY = {
    "silver.orders": "id",
    "gold.daily_revenue": "date, sales_type, source_id",
    "history.order_versions": "id",
}
SILVER_STATE = "clickhouse.silver_orders"
NO_GOLD_USER, NO_GOLD_KEY = "ks_k1_nogold", "k1-nogold-only"
SWITCH_KEY = "executor:ch_sync"


def _report(**facts: Any) -> None:
    path = os.getenv("KS_K1_REPORT")
    if path:
        with open(path, "a", encoding="utf-8") as out:
            out.write(json.dumps(facts, ensure_ascii=False, default=str) + "\n")


async def _ch(sql: str) -> str:
    from core.ch_common import execute

    return await execute(sql)


async def _switch(pool, value: Optional[str]) -> None:
    async with pool.acquire() as conn:
        if value is None:
            await conn.execute("DELETE FROM meta.chain_watermarks WHERE key = $1", SWITCH_KEY)
        else:
            await conn.execute(
                "INSERT INTO meta.chain_watermarks (key, value) VALUES ($1, $2) "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
                SWITCH_KEY, value)


@pytest_asyncio.fixture
async def stores():
    """The fixture in Postgres, no copy of it in ClickHouse, and the job the
    worker's, as in production."""
    from core import ch_history, pg

    await pg.close_pool()
    ch_history.last_heal.clear()
    pool = await pg.get_pool()
    await _fresh(pool)
    await _switch(pool, "rust")
    yield pool
    await _switch(pool, None)
    ch_history.last_heal.clear()
    await pg.close_pool()


async def _fresh(pool) -> None:
    await fixture.seed(pool)
    for name in ORDER_BY:
        for table in (name, f"{name}_staging"):
            await _ch(f"DROP TABLE IF EXISTS {table}")
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM meta.mirror_state WHERE table_name LIKE '%clickhouse.%'")


async def _rebuilt(pool) -> None:
    from core.pg_gold import rebuild_gold
    from core.pg_silver import rebuild_silver

    with patch("core.pg.require_revision", new=AsyncMock()):
        await rebuild_silver(pool=pool)
        await rebuild_gold(pool=pool)


def _worker_logins() -> Dict[str, str]:
    """The worker's own logins, where the harness made them
    (deploy/rust/ks_rust_worker*.sql): every run is made as production's."""
    logins = {}
    if os.getenv("KS_K1_WORKER_PG_DSN"):
        logins["KS_PG_DSN"] = os.environ["KS_K1_WORKER_PG_DSN"]
    if os.getenv("KS_K1_WORKER_CH_USER"):
        logins["KS_CH_USER"] = os.environ["KS_K1_WORKER_CH_USER"]
        logins["KS_CH_PASSWORD"] = os.environ.get("KS_K1_WORKER_CH_PASSWORD", "")
    return logins


def _failed(result: Dict[str, Any]) -> bool:
    return "error" in result or "error" in result.get("history", {})


def _rust(tmp_path, *args: str, **env: str
          ) -> Tuple[Dict[str, Any], k1_golden.Sent, List[Dict[str, Any]], float]:
    """`ks-worker ch-sync` once: its answer, what it sent, what it found."""
    dump = tmp_path / f"rust-{uuid.uuid4().hex[:8]}"
    started = time.perf_counter()
    process = subprocess.run(
        [os.environ["KS_RUST_WORKER_BIN"], "ch-sync", "--dump", str(dump), *args],
        capture_output=True, text=True, timeout=600,
        env={**os.environ, **_worker_logins(), **env})
    elapsed = time.perf_counter() - started
    assert process.stdout.strip(), process.stderr[-4000:]
    result = json.loads(process.stdout)
    assert process.returncode == (1 if _failed(result) else 0), process.stderr[-4000:]
    sent: k1_golden.Sent = []
    for line in (dump / "statements.jsonl").read_text(encoding="utf-8").splitlines():
        record = json.loads(line)
        body = record["body"]
        sent.append((record["sql"], None if body is None else body.encode("utf-8")))
    findings = [json.loads(line) for line in
                (dump / "findings.jsonl").read_text(encoding="utf-8").splitlines()]
    return result, sent, findings, elapsed


async def _states(pool) -> Dict[str, Tuple[Any, ...]]:
    """(failures_since_ok, failing, last_rows, succeeded) by state row."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT table_name, failures_since_ok, last_error IS NOT NULL AS failing, "
            "last_rows, last_ok_at IS NOT NULL AS succeeded FROM meta.mirror_state "
            "WHERE table_name LIKE '%clickhouse.%'")
    return {r["table_name"]: tuple(r)[1:] for r in rows}


async def _tables() -> Dict[str, Tuple[int, str]]:
    return {name: k1_golden.table(await _ch(
        f"SELECT * FROM {name} ORDER BY {order} FORMAT TabSeparated"))
        for name, order in ORDER_BY.items()}


async def _is_pythons(pool, name: str, result: Dict[str, Any], sent: k1_golden.Sent) -> None:
    """The run held to the one Python made, `name` in the record."""
    recorded = k1_golden.run(name)
    said, statements = k1_golden.answer(result), k1_golden.statements(sent)
    assert said == recorded["answer"], f"{name}: {result}"
    for i, (got, want) in enumerate(zip(statements, recorded["statements"])):
        assert got == want, f"{name}: statement {i} is {got}, Python's was {want}"
    assert len(statements) == len(recorded["statements"]), (
        f"{name}: {len(statements)} statement(s), Python sent {len(recorded['statements'])}; "
        f"the last here {statements[-1:]}")
    states = await _states(pool)
    assert states == recorded["states"], f"{name}: {states}"
    if recorded["tables"]:
        tables = await _tables()
        assert tables == recorded["tables"], f"{name}: {tables}"


async def _is_postgres_own() -> None:
    """The copy against Postgres' Silver and Gold, as the night compares them."""
    verdict = await judge.judge()
    assert verdict.complete, verdict.reasons
    assert verdict.issues == [], [(i.check_name, i.description) for i in verdict.issues]


# ─── Python's six runs, made by the worker ───────────────────────────────────

@pytest.mark.asyncio
async def test_a_first_run_ships_what_pythons_did(stores, tmp_path):
    result, sent, findings, seconds = _rust(tmp_path)
    await _is_pythons(stores, "first_run", result, sent)
    await _is_postgres_own()
    assert findings == []
    # The worker's peak memory, for docker-compose.yml's mem_limit: the only
    # children this process has started are the worker's runs.
    import resource
    _report(test="first_run", answer=result, statements=len(sent),
            bytes_sent=sum(len(body or b"") for _, body in sent), rust_s=round(seconds, 2),
            rust_worker_max_rss_kb=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)


@pytest.mark.asyncio
async def test_the_archive_appends_and_heals_as_pythons_did(stores, tmp_path):
    from core import ch_history

    _rust(tmp_path)
    # Late commits into the gaps below the copy's top, new versions above it,
    # versions the copy lost, and a Silver the derivation moved.
    _, versions = fixture.build()
    late = fixture.gaps(versions)[:50]
    top = max(v[0] for v in versions)
    template = versions[0]
    added = [(i,) + template[1:] for i in late + list(range(top + 1, top + 301))]
    async with stores.acquire() as conn:
        await conn.copy_records_to_table(
            "order_versions", schema_name="app", columns=fixture.VERSION_COLUMNS,
            records=added)
        await conn.execute(
            "UPDATE bronze.orders SET grand_total = grand_total + 1 WHERE id % 97 = 0")
    await _rebuilt(stores)
    lost = [v[0] for v in versions[1000:40_000:1000]]
    await _ch(f"ALTER TABLE history.order_versions DELETE WHERE id IN "
              f"({', '.join(map(str, lost))}) SETTINGS mutations_sync = 2")

    result, sent, findings, seconds = _rust(tmp_path, "--history-chunk", "7000")
    await _is_pythons(stores, "appends_and_heals", result, sent)
    await _is_postgres_own()
    [heal] = findings
    assert (heal["key"], heal["severity"]) == ("ch_history_selfhealed", "INFO")
    assert heal["count"] == len(late) + len(lost)
    # And the morning reads the same heal off the row the worker stamped.
    [told] = await ch_history.reconcile_ch_history()
    assert (told.check_name, told.count) == (heal["key"], heal["count"])
    _report(test="appends_and_heals", appended=result["history"]["appended"],
            healed=told.count, rust_s=round(seconds, 2))


@pytest.mark.asyncio
async def test_a_whole_archive_in_chunks_is_the_same(stores, tmp_path):
    result, sent, _, _ = _rust(tmp_path, "--history-chunk", "7000")
    await _is_pythons(stores, "in_chunks", result, sent)
    inserts = sum(1 for sql, _ in sent if sql.startswith("INSERT INTO history."))
    assert inserts == -(-result["history"]["appended"] // 7_000) > 1


@pytest.mark.asyncio
async def test_an_unreachable_clickhouse_fails_the_same_rows(stores, tmp_path):
    result, sent, _, _ = _rust(tmp_path, KS_CH_URL="http://127.0.0.1:9")
    assert set(result) == {"error", "history"} and "error" in result["history"], result
    await _is_pythons(stores, "unreachable", result, sent)


@pytest.mark.asyncio
async def test_a_gold_refused_fails_against_gold_not_silver(stores, tmp_path):
    """A login with no right on `gold`: Silver and the archive ship, Gold
    fails, and each state row says its own half."""
    await _ch(f"DROP USER IF EXISTS {NO_GOLD_USER}")
    await _ch(f"CREATE USER {NO_GOLD_USER} IDENTIFIED WITH plaintext_password BY '{NO_GOLD_KEY}'")
    try:
        for database in ("silver", "history"):
            await _ch(f"GRANT SELECT, INSERT, ALTER, CREATE TABLE, DROP TABLE, TRUNCATE, "
                      f"OPTIMIZE ON {database}.* TO {NO_GOLD_USER}")
        result, sent, _, _ = _rust(tmp_path, KS_CH_USER=NO_GOLD_USER,
                                   KS_CH_PASSWORD=NO_GOLD_KEY)
    finally:
        await _ch(f"DROP USER IF EXISTS {NO_GOLD_USER}")
    assert "Code: 497" in result["error"] and "appended" in result["history"], result
    await _is_pythons(stores, "gold_refused", result, sent)


@pytest.mark.asyncio
async def test_an_empty_silver_ships_empty(stores, tmp_path):
    async with stores.acquire() as conn:
        await conn.execute("DELETE FROM gold.daily_revenue")
        await conn.execute("DELETE FROM silver.orders")
    result, sent, _, _ = _rust(tmp_path)
    assert result["silver_rows"] == result["gold_rows"] == 0
    await _is_pythons(stores, "empty_silver", result, sent)


@pytest.mark.asyncio
async def test_one_silver_two_golds(stores, tmp_path):
    """What the copy is for (OD-08 (a)): one Silver, aggregated by two engines,
    one answer in both grains. The fixture has days on which the fine rows do
    not add up to the roll-up, a buyer having used two channels, so agreeing
    on the one says nothing of the other."""
    from core.ch_silver import compare_gold_cells
    from core.pg_gold import GOLD_COLUMNS

    _rust(tmp_path)
    async with stores.acquire() as conn:
        postgres = [tuple(r) for r in await conn.fetch(
            f"SELECT {', '.join(GOLD_COLUMNS)} FROM gold.daily_revenue")]
    _, clickhouse = await judge.read_copy()
    assert compare_gold_cells(postgres, clickhouse) == []

    source, customers = GOLD_COLUMNS.index("source_id"), GOLD_COLUMNS.index("unique_customers")
    folded: Dict[Tuple[Any, ...], int] = {}
    for row in clickhouse:
        if row[source] is not None:
            folded[row[:2]] = folded.get(row[:2], 0) + row[customers]
    rollups = {row[:2]: row[customers] for row in clickhouse if row[source] is None}
    apart = [day for day, people in rollups.items() if folded.get(day, 0) != people]
    assert len(clickhouse) == len(postgres) > len(rollups) and apart, "both grains, told apart"
    _report(test="two_golds", cells=len(clickhouse), rollups=len(rollups),
            days_that_do_not_fold=len(apart))


# ─── Whose the job is ────────────────────────────────────────────────────────

# К0's contract (`core/job_lease.py`): the key is computed by Postgres here,
# from the formula's own text, and handed to a session that holds it, so the
# worker refusing to run proves it asked for the same number.
LEASE_KEY_SQL = (
    "SELECT ('x' || '6b734a4c' || "
    "left(encode(sha256(convert_to($1, 'UTF8')), 'hex'), 8))::bit(64)::bigint"
)


@pytest.mark.asyncio
async def test_the_switch_and_the_lease_decide_whether_it_ships(stores, tmp_path):
    """Only while `executor:ch_sync` is exactly `rust`, and only under the
    job's lease. A run that is not made sends nothing and stamps nothing."""
    for value in (None, "Rust", "RUST", "rust ", " rust", "python", ""):
        await _switch(stores, value)
        result, sent, _, _ = _rust(tmp_path)
        assert result == {"skipped": True, "reason": "executed_by_python",
                          "executor": "python"}, (value, result)
        assert sent == [], value
    assert await _states(stores) == {}

    await _switch(stores, "rust")
    async with stores.acquire() as conn:
        key = await conn.fetchval(LEASE_KEY_SQL, "ch_sync")
    assert key == 7742613876423907721
    holder = await asyncpg.connect(os.environ["KS_PG_DSN"])
    try:
        assert await holder.fetchval("SELECT pg_try_advisory_lock($1)", key)
        result, sent, _, _ = _rust(tmp_path)
        assert result == {"skipped": True, "reason": "lease_held",
                          "lease": "ch_sync", "lease_key": str(key)}, result
        assert sent == [] and await _states(stores) == {}
        assert await holder.fetchval("SELECT pg_advisory_unlock($1)", key)
    finally:
        await holder.close()
    result, _, _, _ = _rust(tmp_path)
    assert not _failed(result) and "skipped" not in result, result


@pytest.mark.asyncio
async def test_the_workers_login_ships_the_copy_and_writes_nothing_else(stores, tmp_path):
    """deploy/rust/ks_rust_worker_clickhouse.sql: every run here is made as
    that login, and beside the copy's tables it may write none, not even in
    the databases they are in."""
    login = _worker_logins()
    if "KS_CH_USER" not in login:
        pytest.skip("the worker's ClickHouse login is made by rust/harness/k1-ch-sync.sh")
    result, _, _, _ = _rust(tmp_path)
    assert not _failed(result), result

    await _ch("CREATE TABLE IF NOT EXISTS silver.k1_not_the_workers (id Int64) "
              "ENGINE = MergeTree ORDER BY id")
    answers = []
    try:
        with patch.dict(os.environ, login):
            for sql in ("INSERT INTO silver.k1_not_the_workers VALUES (1)",
                        "TRUNCATE TABLE silver.k1_not_the_workers",
                        "DROP TABLE silver.k1_not_the_workers",
                        "TRUNCATE TABLE history.order_versions",
                        "DROP TABLE history.order_versions",
                        "CREATE TABLE gold.k1_of_its_own (id Int64) ENGINE = MergeTree ORDER BY id",
                        "CREATE DATABASE k1_of_its_own"):
                try:
                    await _ch(sql)
                    answers.append((sql, "done"))
                except Exception as e:  # noqa: BLE001 — the refusal's text is the answer
                    answers.append((sql, "refused" if "Code: 497" in str(e) else str(e)[:200]))
    finally:
        await _ch("DROP TABLE IF EXISTS silver.k1_not_the_workers")
        await _ch("DROP TABLE IF EXISTS gold.k1_of_its_own")
        await _ch("DROP DATABASE IF EXISTS k1_of_its_own")
    assert [said for _, said in answers] == ["refused"] * len(answers), answers


# ─── The night's judge on real stores (core/ch_rust_shadow.py) ───────────────

async def _rebuilt_before_the_ships(pool) -> None:
    """Move Postgres' two rebuild stamps an hour back, a night on which Silver
    was last rebuilt before the copy shipped, and forget every night the judge
    has journalled."""
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE meta.mirror_state SET last_ok_at = last_ok_at - interval '1 hour' "
            "WHERE table_name IN ('silver.orders', 'gold.daily_revenue')")
        await conn.execute(
            "DELETE FROM app.data_quality_issues WHERE run_id IN "
            "(SELECT run_id FROM app.data_quality_runs WHERE layer = 'rust_shadow')")
        await conn.execute("DELETE FROM app.data_quality_runs WHERE layer = 'rust_shadow'")


async def _journalled(pool) -> List[Tuple[Any, ...]]:
    """(status, without an error, CRITICAL findings, WARN findings) by run."""
    async with pool.acquire() as conn:
        return [tuple(r) for r in await conn.fetch(
            "SELECT status, error_message IS NULL, critical_count, warn_count "
            "FROM app.data_quality_runs WHERE layer = 'rust_shadow' ORDER BY run_id")]


@pytest.mark.asyncio
async def test_a_night_finds_the_workers_copy_clean_and_judges_it_once(stores, tmp_path):
    _rust(tmp_path)
    await _rebuilt_before_the_ships(stores)
    now = datetime.now(timezone.utc)        # one clock: a run across Kyiv's midnight is two nights
    first = await judge.run_nightly(now=now, final=False)
    assert first.spoke and first.run_id and first.issues == [] and first.error is None, first
    assert first.result["compared"] == ["silver", "gold"]
    again = await judge.run_nightly(now=now, final=True)
    assert again.result == {"skipped": "tonight's comparison is journalled"}
    assert await _journalled(stores) == [("PASS", True, 0, 0)]
    _report(test="night_clean", result=first.result)


@pytest.mark.asyncio
async def test_a_night_names_what_the_copy_got_wrong(stores, tmp_path):
    """A row, a cell and a cell's absence, each on a fresh ship; and a version
    the archive lost, which is the morning's to find and the worker's next
    ship's to put back."""
    from core import ch_history

    _rust(tmp_path)
    await _rebuilt_before_the_ships(stores)
    async with stores.acquire() as conn:
        order = await conn.fetchval("SELECT min(id) FROM silver.orders")
        day = await conn.fetchval("SELECT min(date) FROM gold.daily_revenue")
        version = await conn.fetchval("SELECT min(id) FROM app.order_versions")
        cells = await conn.fetchval("SELECT count(*) FROM gold.daily_revenue "
                                    "WHERE date = $1 AND source_id IS NULL", day)
    sample = day.year * 10000 + day.month * 100 + day.day

    async def found_after(sql: str) -> List[Tuple[str, str, int, set]]:
        _rust(tmp_path)
        await _ch(f"{sql} SETTINGS mutations_sync = 2")
        verdict = await judge.judge()
        # A Silver that differs does not keep Gold from being compared.
        assert verdict.complete and verdict.differs, verdict
        return [(i.check_name, i.severity.value, i.count, set(i.sample_ids))
                for i in verdict.issues]

    assert await found_after(
        f"ALTER TABLE silver.orders UPDATE grand_total = grand_total + toDecimal64(1, 2) "
        f"WHERE id = {order}") == [("ch_silver_roundtrip", "CRITICAL", 1, {order})]
    assert await found_after(
        f"ALTER TABLE gold.daily_revenue UPDATE revenue = revenue + toDecimal64(1, 2) "
        f"WHERE date = '{day}' AND source_id IS NULL") == [
            ("ch_engines_gold_mismatch", "CRITICAL", cells, {sample})]
    assert await found_after(
        f"ALTER TABLE gold.daily_revenue DELETE WHERE date = '{day}' AND source_id IS NULL"
    ) == [("ch_engines_gold_missing", "CRITICAL", cells, {sample})]
    attempt = await judge.run_nightly(final=False)
    assert attempt.spoke and attempt.error is None
    assert await _journalled(stores) == [("CRITICAL", True, 1, 0)]

    _rust(tmp_path)
    await _ch(f"ALTER TABLE history.order_versions DELETE WHERE id = {version} "
              f"SETTINGS mutations_sync = 2")
    [lost] = await ch_history.reconcile_ch_history()
    assert (lost.check_name, lost.severity.value) == ("ch_history_buckets", "CRITICAL")
    result, _, _, _ = _rust(tmp_path)
    assert result["history"] == {"appended": 1}
    [healed] = await ch_history.reconcile_ch_history()
    assert (healed.check_name, healed.severity.value) == ("ch_history_selfhealed", "INFO")
    _report(test="night_names_what_is_wrong", order=order, day=str(day), version=version)


@pytest.mark.asyncio
async def test_a_night_waits_for_a_silver_not_shipped_yet(stores, tmp_path):
    """Postgres rebuilt Silver after the ship: a difference that is nobody's
    fault, waited out attempt after attempt, said by the last one, and gone
    with the next ship."""
    _rust(tmp_path)
    await _rebuilt_before_the_ships(stores)
    async with stores.acquire() as conn:
        await conn.execute(
            "UPDATE bronze.orders SET grand_total = grand_total + 1 WHERE id % 97 = 0")
    await _rebuilt(stores)

    waiting = await judge.run_nightly(final=False)
    assert not waiting.spoke and waiting.result["compared"] == []
    assert waiting.result["pending"], waiting
    assert await _journalled(stores) == []

    last = await judge.run_nightly(final=True)
    assert [i.check_name for i in last.issues] == ["gold_values_unwatched"] and last.error
    assert await _journalled(stores) == [("FAILED", False, 1, 0)]

    _rust(tmp_path)
    settled = await judge.run_nightly(final=False)      # a failed run judged nothing
    assert settled.spoke and settled.issues == [] and settled.error is None, settled
    _report(test="night_waits", reasons=waiting.result["pending"])


# ─── The loop: when the first ship comes ─────────────────────────────────────

@contextmanager
def _loop(tmp_path, killed: bool = False, **env: str) -> Iterator[Callable[[], str]]:
    """`ks-worker run` for the length of the block, as compose runs it; yields
    what it has said so far. `killed` ends it as the kernel would, unasked."""
    log = tmp_path / f"run-{uuid.uuid4().hex[:8]}.log"

    def said() -> str:
        return log.read_text(encoding="utf-8")

    with open(log, "w", encoding="utf-8") as out:
        worker = subprocess.Popen(
            [os.environ["KS_RUST_WORKER_BIN"], "run"], stdout=out, stderr=out,
            env={**os.environ, **_worker_logins(), "KS_PG_POOL_MAX": "2",
                 "KS_WORKER_SHADOW": "ch_sync,k2", **env})
    try:
        yield said
        assert worker.poll() is None, said()[-3000:]
    finally:
        worker.kill() if killed else worker.terminate()
        worker.wait(timeout=60)


async def _until(met: Callable[[], Awaitable[bool]], seconds: float) -> float:
    """How long until `met()` is true; fails past `seconds`."""
    started = time.monotonic()
    while not await met():
        assert time.monotonic() - started < seconds, f"not within {seconds} s"
        await asyncio.sleep(0.1)
    return time.monotonic() - started


async def _attempted(pool) -> Optional[datetime]:
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT last_attempted_at FROM meta.mirror_state WHERE table_name = $1", SILVER_STATE)


@pytest.mark.asyncio
async def test_a_restarted_worker_ships_an_old_copy_at_once_and_a_fresh_one_in_its_time(
        stores, tmp_path):
    """The first ship is due an hour after the last good one, not an hour after
    the start: deploys closer together than that kept the copy from ever being
    made, and the morning's own ship hid it. A ship that failed since does not
    count. Mutation: start the loop's tick an hour after the process, ship at
    every start, or count from the last attempt."""
    _rust(tmp_path)
    async with stores.acquire() as conn:
        await conn.execute("UPDATE meta.mirror_state SET last_ok_at = now() - interval '2 hours', "
                           "last_attempted_at = now() - interval '20 minutes', "
                           "failures_since_ok = 1, last_error = 'away' "
                           "WHERE table_name = $1", SILVER_STATE)

    with _loop(tmp_path) as said:
        async def shipped() -> bool:
            return "ClickHouse sync: " in said()

        took = await _until(shipped, 60)
        ship = await _attempted(stores)
        await asyncio.sleep(5)
        assert await _attempted(stores) == ship, "a second ship within seconds of the first"
        assert re.search(r"ch_sync first in 0 s \(last good ship 72\d\d s ago, last try 12\d\d s ago\)",
                         said()), said()
        assert said().count("ClickHouse sync: ") == 1, said()
        # Names the server's list still carries: said once each, and harmless.
        for gone in ("ch_sync", "k2"):
            assert said().count(f"KS_WORKER_SHADOW lists {gone}, whose shadow is gone") == 1
    assert (await _states(stores))[SILVER_STATE][:2] == (0, False), "the ship failed"
    assert ship is not None and (datetime.now(timezone.utc) - ship).total_seconds() < 120

    with _loop(tmp_path) as said:
        async def asked() -> bool:
            return "ch_sync first in" in said()

        await _until(asked, 30)
        await asyncio.sleep(5)
        found = re.search(r"ch_sync first in (\d+) s \(last good ship (\d+) s ago, ", said())
        assert found, said()
        due, since = map(int, found.groups())
        assert 3480 < due <= 3600 and abs(due + since - 3600) <= 1, said()
        assert await _attempted(stores) == ship, "a fresh copy was shipped at the start"
        assert "ClickHouse sync: " not in said()
    _report(test="restarts", shipped_after_s=round(took, 2), fresh_copy_due_in_s=due)


@pytest.mark.asyncio
async def test_a_ship_that_fails_at_the_start_waits_its_hour(stores, tmp_path):
    """No good ship on record, so it is due at once, and ClickHouse is away.
    Mutation: the first ship tried again until it succeeds."""
    async def failed() -> bool:
        return (await _states(stores)).get(SILVER_STATE, (0,))[0] > 0

    with _loop(tmp_path, KS_CH_URL="http://127.0.0.1:9") as said:
        await _until(failed, 30)
        await asyncio.sleep(5)
        assert "ch_sync first in 0 s (no good ship recorded, no try recorded)" in said(), said()
        assert said().count("ClickHouse sync: ") == 1, said()
    assert (await _states(stores))[SILVER_STATE] == (1, True, None, False)


@pytest.mark.asyncio
async def test_a_ship_that_took_the_worker_down_does_not_go_round_with_it(stores, tmp_path):
    """Docker starts a dead worker again at once, and what KeyCRM sends is the
    same worker's to write: a ship that kills it (a crash, the memory limit)
    must not be the first thing it does every time. Mutation: stamp a try only
    when it ends, or let the start read the last good ship alone."""
    _rust(tmp_path)
    async with stores.acquire() as conn:
        await conn.execute("UPDATE meta.mirror_state SET last_ok_at = now() - interval '2 hours', "
                           "last_attempted_at = now() - interval '1 hour', "
                           "failures_since_ok = 1, last_error = 'away' "
                           "WHERE table_name = $1", SILVER_STATE)
    in_flight = asyncio.Event()

    async def silent(reader, writer) -> None:
        in_flight.set()
        await reader.read()     # a ClickHouse that is asked and never answers
        writer.close()

    server = await asyncio.start_server(silent, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server:
        with _loop(tmp_path, killed=True, KS_CH_URL=f"http://127.0.0.1:{port}") as said:
            await asyncio.wait_for(in_flight.wait(), 60)
            assert "ch_sync first in 0 s" in said(), said()
    async with stores.acquire() as conn:
        good, *failed = await conn.fetchrow(
            "SELECT extract(epoch FROM now() - last_ok_at)::int, failures_since_ok, last_error "
            "FROM meta.mirror_state WHERE table_name = $1", SILVER_STATE)
    assert good >= 7200 and failed == [1, "away"], "a try that only began changed what stood"

    begun = await _attempted(stores)
    with _loop(tmp_path) as said:
        async def asked() -> bool:
            return "ch_sync first in" in said()

        await _until(asked, 30)
        await asyncio.sleep(5)
        found = re.search(r"ch_sync first in (\d+) s \(last good ship 72\d\d s ago, "
                          r"last try (\d+) s ago\)", said())
        assert found, said()
        due, tried = map(int, found.groups())
        assert tried < 60 and abs(due + tried - 600) <= 1, said()
        assert "ClickHouse sync: " not in said() and await _attempted(stores) == begun
    _report(test="after_a_kill", next_ship_in_s=due)
