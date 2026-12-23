"""The Rust worker's Postgres connections fit its login.

`ks_rust_worker` may hold `CONNECTION LIMIT` sessions
(deploy/rust/ks_rust_worker.sql). The worker opens them in two places: the
pool (`PgSettings::pool`, at most `KS_PG_POOL_MAX`, the rust-worker
service's environment in docker-compose.yml) and the lease
(`PgAdvisoryLease::try_acquire`, a connection of its own for the length of a
run). `run` builds one pool, takes leases only in its own loop, which awaits
the copy, the derivation and its shadow in turn, so one lease at a time, and
spawns nothing but the К2 live loop, which runs on that pool. The derivation's
second lock, web's heavy-job lock, is taken on its lease's session
(`Lease::try_also`) and opens none. So the pool's size plus one lease must fit
the limit, with one to spare: a run's lease opens the moment the last one's
closed, and Postgres may still be counting that one.
`tests/integration/test_rust_k3_live.py` counts them on a running worker.

Kills: #444, whose live loop built a pool of two beside the main pool's two
and the lease's one. The login refused the fifth session, and from that
deploy on 2026-12-05 the replay of К2's shadow could not connect.
"""
from __future__ import annotations

import re
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
SQL = re.sub(r"--[^\n]*", "", (REPO / "deploy/rust/ks_rust_worker.sql").read_text())
COMPOSE = yaml.safe_load((REPO / "docker-compose.yml").read_text(encoding="utf-8"))
WORKER = REPO / "rust/crates/ks-worker/src"
MAIN = (WORKER / "main.rs").read_text()
LIVE = (WORKER / "k2_live.rs").read_text()

# What opens a Postgres connection in sqlx.
OPENS = re.compile(
    r"PgPoolOptions\s*::\s*new|PgListener\s*::\s*connect|PgConnection\s*::\s*connect"
    r"|PgPool\s*::\s*connect|\.connect_lazy(?:_with)?\s*\(")
# Where the worker's crates may: the pool and the lease.
OPENERS = {"rust/crates/ks-core/src/pg.rs", "rust/crates/ks-core/src/lease.rs"}


def _code(path: Path) -> str:
    """The file without its `//` comments, so prose naming a call is not one."""
    return re.sub(r"(^|\s)//[^\n]*", r"\1", path.read_text())


def _body(source: str, signature: str) -> str:
    start = source.index(signature)
    depth, i = 0, source.index("{", start)
    for j in range(i, len(source)):
        depth += {"{": 1, "}": -1}.get(source[j], 0)
        if depth == 0:
            return source[i:j + 1]
    raise AssertionError(f"no end to {signature}")


def _limit() -> int:
    found = re.findall(r"ALTER ROLE ks_rust_worker\b[^;]*\bCONNECTION LIMIT (\d+)", SQL)
    assert len(found) == 1, found
    return int(found[0])


def _pool_max() -> int:
    env = COMPOSE["services"]["rust-worker"]["environment"]
    return int(env["KS_PG_POOL_MAX"])


def test_only_the_pool_and_the_lease_open_a_connection():
    opening = {
        str(path.relative_to(REPO))
        for crate in ("ks-core", "ks-worker")
        for path in (REPO / "rust/crates" / crate / "src").rglob("*.rs")
        if OPENS.search(_code(path))}
    assert opening == OPENERS


def test_run_builds_one_pool_and_spawns_only_the_live_loop_on_it():
    run = _body(MAIN, "async fn run() -> ExitCode")
    assert len(re.findall(r"\.pool\(\)", run)) == 1
    # The live loop, by `run` and by `k2-live` alone, each on its command's
    # one pool; its third argument is the stop a signal sets (К2 step 5b).
    spawned = re.findall(r"tokio::spawn\(\s*([\w:]+)\((.*?)\)\s*\);", MAIN, re.S)
    assert [name for name, _ in spawned] == ["k2_live::serve"] * 2, spawned
    for _, args in spawned:
        given = [arg.strip() for arg in args.split(",") if arg.strip()]
        assert given[:2] == ["pool.clone()", "settings.timeout"] and len(given) == 3, args
    assert re.search(r"pub async fn serve\(pool: PgPool\b", LIVE)
    # The stop's own task waits for a signal and touches no connection.
    stop_on = _body(LIVE, "pub fn stop_on<S>(signal: S)")
    assert "pool" not in stop_on and "sqlx" not in stop_on


def test_only_the_run_loop_takes_a_lease():
    for path in WORKER.rglob("*.rs"):
        if path.name != "main.rs":
            assert "PgAdvisoryLease" not in _code(path), path.name
    leasing = {name for name in re.findall(r"async fn (\w+)\(", MAIN)
               if "PgAdvisoryLease" in _body(MAIN, f"async fn {name}(")}
    assert leasing == {"run_once", "leased"}
    # `leased` is the derivation's, live and shadow, each holding it for its
    # own run; every one awaited in the loop's turn, never spawned beside it.
    holding = {name for name in re.findall(r"async fn (\w+)\(", MAIN)
               if re.search(r"\bleased\(", _body(MAIN, f"async fn {name}("))}
    assert holding == {"derive_shadow", "derive_live"}
    run = _body(MAIN, "async fn run() -> ExitCode")
    for name in leasing | holding:
        assert f"tokio::spawn({name}" not in run.replace(" ", ""), name


def test_the_heavy_lock_is_tried_on_the_leases_session_and_opens_none():
    """К3 step 4. The run's session carries the job's lease and web's
    heavy-job lock, both only ever tried."""
    lease = _code(REPO / "rust/crates/ks-core/src/lease.rs")
    also = _body(lease, "pub async fn try_also(")
    assert "TRY_LOCK_SQL" in also and "&mut self.conn" in also
    assert not OPENS.search(also)
    assert 'TRY_LOCK_SQL: &str = "SELECT pg_try_advisory_lock($1::bigint)"' in lease
    under = _body(MAIN, "async fn derive_under(")
    assert under.index("derive::decide(") < under.index(
        "lease.try_also(derive::CONTRACT.heavy_lock_key)") < under.index("derive::run_live(")


def test_the_pool_and_one_lease_fit_the_login():
    assert _pool_max() + 1 < _limit()


def test_a_run_by_hand_fits_beside_an_idle_worker_and_is_refused_beside_a_run():
    """`docker exec ks-rust-worker ks-worker derive --target live --force`, web's
    lever: a pooled connection and a lease of its own, beside the running
    worker's pool. In the middle of a run of the worker's, whose lease is a
    third session, that is one session more than the login has, so the run by
    hand is refused; it must then say so and ask to be asked again
    (tests/integration/test_rust_k3_live.py holds it to that)."""
    by_hand = _body(MAIN, "async fn derive_once(")
    assert re.search(r"pool_min: 0,\s+pool_max: 1,\s+\.\.settings", by_hand)
    pool, its_lease, hand = _pool_max(), 1, 1 + 1
    assert pool + hand <= _limit() < pool + its_lease + hand
    assert "error.login_full()" in _body(MAIN, "async fn leased(")


def _tz(service: str) -> str:
    env = COMPOSE["services"][service]["environment"]
    if isinstance(env, dict):
        return str(env["TZ"])
    found = [item.split("=", 1)[1] for item in env if item.startswith("TZ=")]
    assert len(found) == 1, found
    return found[0]


def test_the_worker_reads_a_stamp_without_an_offset_in_webs_zone():
    """asyncpg sends a naive datetime in Python's local zone, web's `TZ`; the
    worker reads one in its own (`ks_worker::py::process_zone`, set at
    start), so the two must name one zone (К2 step 5a)."""
    assert _tz("rust-worker") == _tz("web")
    assert re.search(r"py::set_local_zone\(zone\)", MAIN)


def test_the_worker_reads_the_floor_web_reads():
    """The live derivation's floor (К3 step 4): web's twins date their grace by
    `KS_PG_SILVER_INTERVAL_S`, and web gets it from the same `.env`."""
    env = COMPOSE["services"]["rust-worker"]["environment"]
    assert env["KS_PG_SILVER_INTERVAL_S"] == "${KS_PG_SILVER_INTERVAL_S:-600}"
    assert ".env" in COMPOSE["services"]["web"]["env_file"]


def test_a_live_run_remembers_when_it_started_and_that_it_did():
    """Python's `_pg_derive_started` and `_pg_derive_ran` (DN-05a). Kills: a
    run whose journal row could not be written followed by another a minute
    later, and the next, for as long as it cannot; and a worker that takes
    every tick for its first."""
    under = _body(MAIN, "async fn derive_under(")
    ran = under.index("derive::run_live(")
    for kept in ("runs.first_tick = false;", "runs.started = Some(chrono::Utc::now());"):
        assert under.index("lease.try_also(") < under.index(kept) < ran, kept
    assert "last_started: runs.started," in under and "force, runs.first_tick)" in under
    derive = (WORKER / "derive.rs").read_text()
    assert "last_attempt.max(settings.last_started)," in _body(derive, "pub async fn decide(")
    run = _body(MAIN, "async fn run() -> ExitCode")
    assert run.count("LiveRuns {") == 1 and "&mut live_runs" in run
