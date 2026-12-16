"""The Rust worker's Postgres connections fit its login.

`ks_rust_worker` may hold `CONNECTION LIMIT` sessions
(deploy/rust/ks_rust_worker.sql). The worker opens them in two places: the
pool (`PgSettings::pool`, at most `KS_PG_POOL_MAX`, the rust-worker
service's environment in docker-compose.yml) and the lease
(`PgAdvisoryLease::try_acquire`, a connection of its own for the length of a
run). `run` builds one pool, takes leases only in its own loop, which awaits
the copy, the shadow's replay and the derivation's shadow in turn, so one
lease at a time, and spawns nothing but the К2 live loop, which runs on that
pool. So the pool's size plus one lease must fit the limit.

Kills: #444, whose live loop built a pool of two beside the main pool's two
and the lease's one. The login refused the fifth session, and from that
deploy on 2026-12-05 the shadow's replay could not connect.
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
    assert leasing == {"run_once", "replay_k2", "derive_shadow"}
    # Each awaited in the loop's turn, never spawned beside it.
    run = _body(MAIN, "async fn run() -> ExitCode")
    for name in leasing:
        assert f"tokio::spawn({name}" not in run.replace(" ", ""), name


def test_the_pool_and_one_lease_fit_the_login():
    assert _pool_max() + 1 <= _limit()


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
