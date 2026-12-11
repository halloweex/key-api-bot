r"""The contract `ks_worker::derive` (rust/crates/ks-worker/src/derive.rs) is held to.

К3 step 1, second half (the plan, revision 4): the `pg_warehouse_derive` job
as library code in the Rust worker. Postgres runs the SQL — Silver's and
Gold's rebuilds, the validation, the journal, the UTM parse's statements —
and the worker sends Python's text for it, never a copy made by hand. So the
text is recorded here from Python itself: each step the job takes
(`core/pg_silver.py`, `core/pg_gold.py`, `core/pg_derivation.py`,
`core/pg_utm_parse.py`) is run against a connection that records what it is
sent, and the file `rust/contract/derive.json` carries:

* `targets.live`: every statement in the order Python sends it, named by the
  step it belongs to, with the constants it binds (the layer, the state
  rows, the advisory key);
* `targets.shadow`: the same statements over the shadow's tables
  (`SHADOW_TABLES`, each live name with `_rust`), its state rows
  (`rust_shadow.<table>`, as К1's and К2's), its own advisory key, and the
  one statement only the shadow has: what it last built
  (`SHADOW_BUILT_SQL`), since the live signal's `built` is Python's;
* the job's constants: the heartbeat, the floor and its variable, the
  journal's bound, the known sales types, the high-water key;
* `due_cases`: `pg_derivation.due`'s answer over a grid of its inputs.

`rust/crates/ks-worker/tests/k3_derive_contract.rs` holds the port to the
file and `tests/unit/test_rust_k3_derive_contract.py` holds the file to the
app. `tests/integration/test_rust_k3_derive.py` runs Python's job and the
worker's shadow on one Postgres (CI's `k3` job). No data here.

Regenerate (in the Python image CI uses, CPython 3.14):

    python tests/rust_k3_derive_contract.py
"""
from __future__ import annotations

import asyncio
import json
import pathlib
import re
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, patch

ROOT = pathlib.Path(__file__).resolve().parent.parent
PATH = ROOT / "rust" / "contract" / "derive.json"

# What the shadow writes beside each live table. The live tables are
# Python's, the shadows the worker's alone.
SHADOW_TABLES: Dict[str, str] = {
    "silver.orders": "silver.orders_rust",
    "gold.daily_revenue": "gold.daily_revenue_rust",
    "silver.order_utm": "silver.order_utm_rust",
    "meta.derivation_runs": "meta.derivation_runs_rust",
}
SHADOW_STATE_PREFIX = "rust_shadow."
# The shadow parse's own advisory key, so it never waits on, or holds up, a
# live parse: `int.from_bytes(b"ks:utmR", "big")`, beside the live
# `ADVISORY_LOCK_KEY`, `int.from_bytes(b"ks:utm", "big")`.
SHADOW_ADVISORY_LOCK_KEY = int.from_bytes(b"ks:utmR", "big")
# What the shadow last built: the live signal's `built` is Python's, so the
# shadow is owed when the live `requested` has moved past the `requested_seen`
# of its own last run that did not fail.
SHADOW_BUILT_SQL = (
    "SELECT requested_seen, ended_at FROM meta.derivation_runs_rust\n"
    "WHERE layer = $1 AND error IS NULL ORDER BY id DESC LIMIT 1"
)


# ─── a connection that records what Python sends ─────────────────────────────

class _Transaction:
    async def __aenter__(self) -> "_Transaction":
        return self

    async def __aexit__(self, *exc: Any) -> bool:
        return False


class _Connection:
    """asyncpg's connection, as far as the job uses one: each call recorded
    as `(method, text, args)`, each fetch answered from `answers` in order."""

    def __init__(self, answers: List[Any]) -> None:
        self.calls: List[Tuple[str, str, Tuple[Any, ...]]] = []
        self._answers = list(answers)

    def _answer(self) -> Any:
        return self._answers.pop(0)

    async def execute(self, sql: str, *args: Any) -> str:
        self.calls.append(("execute", sql, args))
        return "UPDATE 1"

    async def executemany(self, sql: str, rows: List[Tuple[Any, ...]]) -> None:
        self.calls.append(("executemany", sql, (len(rows),)))

    async def fetch(self, sql: str, *args: Any) -> Any:
        self.calls.append(("fetch", sql, args))
        return self._answer()

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.calls.append(("fetchrow", sql, args))
        return self._answer()

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.calls.append(("fetchval", sql, args))
        return self._answer()

    def transaction(self, **options: Any) -> _Transaction:
        self.calls.append(("transaction", "", tuple(sorted(options.items()))))
        return _Transaction()


class _Acquired:
    def __init__(self, conn: _Connection) -> None:
        self._conn = conn

    async def __aenter__(self) -> _Connection:
        return self._conn

    async def __aexit__(self, *exc: Any) -> bool:
        return False


class _Pool:
    def __init__(self, conn: _Connection) -> None:
        self._conn = conn

    def acquire(self) -> _Acquired:
        return _Acquired(self._conn)


class _Calls:
    """The recorded calls, taken in order and each held to its method."""

    def __init__(self, calls: List[Tuple[str, str, Tuple[Any, ...]]]) -> None:
        self._calls = list(calls)

    def take(self, method: str, starts: str = "") -> Tuple[str, Tuple[Any, ...]]:
        got, sql, args = self._calls.pop(0)
        assert got == method, (got, method, sql)
        assert sql.lstrip().startswith(starts), (starts, sql)
        return sql, args

    def done(self) -> None:
        assert not self._calls, self._calls


def _record(step, answers: List[Any]) -> _Calls:
    conn = _Connection(answers)
    asyncio.run(step(conn))
    return _Calls(conn.calls)


# ─── the steps, as Python sends them ─────────────────────────────────────────

AT = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)


def _signal() -> Dict[str, Any]:
    from core import pg_derivation as d

    read = _record(d.read_owed, [{"requested": 2, "built": 1, "built_at": None}])
    owed, owed_args = read.take("fetchrow", "SELECT requested, built, built_at")
    read.done()
    attempt = _record(d.last_attempt_at, [None])
    last, _ = attempt.take("fetchval", "SELECT max(started_at)")
    attempt.done()
    complete = _record(lambda c: d.complete(c, 2), [])
    done, _ = complete.take("execute", "UPDATE meta.derivation_signal")
    complete.done()
    heal = _record(lambda c: d.heal_dropped_marks(c, AT), [])
    healed, heal_args = heal.take("execute", "UPDATE meta.mirror_state")
    heal.done()
    tail = _record(d.clear_tail_failures, [])
    tail_ok, tail_args = tail.take("execute", "UPDATE meta.mirror_state")
    tail.done()
    assert owed_args == (d.LAYER,)
    return {"read_owed": owed, "last_attempt": last, "complete": done,
            "heal": healed, "heal_state_row": heal_args[0],
            "heal_margin_s": heal_args[2].total_seconds(),
            "tail_ok": tail_ok, "tail_state_row": tail_args[0]}


def _rebuilds() -> Dict[str, Any]:
    from core import pg_gold, pg_silver

    with patch("core.pg.require_revision", new=AsyncMock()):
        silver = _record(lambda c: pg_silver.rebuild_silver(pool=_Pool(c)), [3, AT])
        gold = _record(lambda c: pg_gold.rebuild_gold(pool=_Pool(c)), [5, 2])
    silver.take("transaction")
    s_lock, _ = silver.take("execute", "SET LOCAL lock_timeout")
    s_clear, _ = silver.take("execute", "DELETE FROM")
    s_insert, _ = silver.take("execute", "WITH")
    s_count, _ = silver.take("fetchval", "SELECT count(*)")
    s_mark, s_mark_args = silver.take("execute", "INSERT INTO meta.mirror_state")
    silver.take("fetchval", "SELECT now()")  # the process's first-rebuild stamp
    silver.done()
    gold.take("transaction")
    g_lock, _ = gold.take("execute", "SET LOCAL lock_timeout")
    g_clear, _ = gold.take("execute", "DELETE FROM")
    g_insert, _ = gold.take("execute", "INSERT INTO")
    g_rows, _ = gold.take("fetchval", "SELECT count(*)")
    g_cells, _ = gold.take("fetchval", "SELECT count(*)")
    g_mark, g_mark_args = gold.take("execute", "INSERT INTO meta.mirror_state")
    gold.done()
    assert s_mark == g_mark
    return {
        "watermark_ok": s_mark,
        "silver": {"lock_timeout": s_lock, "clear": s_clear, "insert": s_insert,
                   "count": s_count, "state_row": s_mark_args[0]},
        "gold": {"lock_timeout": g_lock, "clear": g_clear, "insert": g_insert,
                 "count": g_rows, "cells": g_cells, "state_row": g_mark_args[0]},
    }


def _validation() -> Dict[str, Any]:
    from core import pg_derivation as d
    from core.duckdb_constants import KNOWN_SALES_TYPES

    def totals(known: str) -> Dict[str, Any]:
        return {"bronze_orders": 1, "bronze_max_mirrored_at": None, "silver_rows": 1,
                "silver_revenue": Decimal("1"), "gold_revenue": Decimal("1"),
                "gold_revenue_known": Decimal(known)}

    whole = _record(d.validate, [totals("1"), 0, 0, 0])
    short = _record(d.validate, [totals("0"), 0, 0, 0, []])
    statements: Dict[str, Any] = {}
    for calls, exhaustive in ((whole, True), (short, False)):
        _, options = calls.take("transaction")
        sql, args = calls.take("fetchrow", "SELECT")
        found = {"options": dict(options), "totals": sql,
                 "missing": calls.take("fetchval", "SELECT count(*)")[0],
                 "extra": calls.take("fetchval", "SELECT count(*)")[0],
                 "rollup": calls.take("fetchval", "SELECT count(*)")[0]}
        assert list(args[0]) == list(KNOWN_SALES_TYPES)
        if not exhaustive:
            found["unknown"] = calls.take("fetch", "SELECT sales_type")[0]
        calls.done()
        for key, text in found.items():
            assert statements.get(key, text) == text, key
        statements.update(found)
    return statements


def _journal() -> Dict[str, Any]:
    from core import pg_derivation as d

    run = _record(lambda c: d.record_run(c, trigger="manual", started_at=AT), [d.RUNS_KEPT + 7])
    run.take("transaction")
    insert, args = run.take("fetchval", "INSERT INTO meta.derivation_runs")
    bound, bound_args = run.take("execute", "DELETE FROM meta.derivation_runs")
    run.done()
    assert len(args) == 12 and bound_args == (7,)
    return {"insert": insert, "bound": bound}


def _utm_parse() -> Dict[str, Any]:
    from core import pg_utm_parse as p

    record = (1, "UTM: utm_source: ig", AT)
    with patch("core.pg.require_revision", new=AsyncMock()), \
            patch("core.pg_utm_parse.capture_verdicts", new=AsyncMock(return_value=True)):
        calls = _record(lambda c: p.parse_incremental(pool=_Pool(c)), [[record], 1])
    calls.take("transaction")
    lock, _ = calls.take("execute", "SET LOCAL lock_timeout")
    advisory, advisory_args = calls.take("execute", "SELECT pg_advisory_xact_lock")
    select, _ = calls.take("fetch", "SELECT o.id, o.manager_comment, o.updated_at")
    upsert, _ = calls.take("executemany", "INSERT INTO")
    count, _ = calls.take("fetchval", "SELECT count(*)")
    mark, mark_args = calls.take("execute", "INSERT INTO meta.mirror_state")
    calls.done()
    assert advisory_args == (p.ADVISORY_LOCK_KEY,)
    return {"lock_timeout": lock, "advisory": advisory, "advisory_key": p.ADVISORY_LOCK_KEY,
            "select": select, "upsert": upsert, "count": count, "watermark_ok": mark,
            "state_row": mark_args[0], "columns": list(p.UTM_COLUMNS), "chunk": p.CHUNK}


# ─── the shadow's names ──────────────────────────────────────────────────────

def _shadow_text(sql: str) -> str:
    """`sql` over the shadow's tables: each live name, whole, as its shadow."""
    for live, shadow in SHADOW_TABLES.items():
        sql = re.sub(rf"(?<![\w.]){re.escape(live)}(?!\w)", shadow, sql)
    return sql


def _shadow(live: Any, *, key: str = "") -> Any:
    if isinstance(live, dict):
        return {k: _shadow(v, key=k) for k, v in live.items()}
    if isinstance(live, str):
        if key in ("state_row", "heal_state_row", "tail_state_row"):
            return SHADOW_STATE_PREFIX + live
        return _shadow_text(live)
    if key == "advisory_key":
        return SHADOW_ADVISORY_LOCK_KEY
    return live


def _target(signal: Dict[str, Any], rebuilds: Dict[str, Any], validation: Dict[str, Any],
            journal: Dict[str, Any], utm: Dict[str, Any]) -> Dict[str, Any]:
    return {"signal": signal, **rebuilds, "validation": validation, "journal": journal,
            "utm": utm}


# ─── due ─────────────────────────────────────────────────────────────────────

def _due_cases() -> List[List[Any]]:
    from core import pg_derivation as d

    now = AT
    stamp = lambda minutes: None if minutes is None else now - timedelta(minutes=minutes)  # noqa: E731
    cases: List[List[Any]] = []
    for requested, built in ((1, 1), (2, 1)):
        for built_at in (None, 30, 60, 61):
            for attempt in (None, 0, 9, 10, 11):
                for floor_s in (600, 0):
                    for first_tick in (False, True):
                        for force in (False, True):
                            given = {"requested": requested, "built": built,
                                     "built_at": _iso(stamp(built_at)),
                                     "last_attempt": _iso(stamp(attempt)),
                                     "now": _iso(now), "floor_s": floor_s,
                                     "first_tick": first_tick, "force": force}
                            run, why = d.due(
                                requested=requested, built=built, built_at=stamp(built_at),
                                last_attempt=stamp(attempt), now=now,
                                floor=timedelta(seconds=floor_s), first_tick=first_tick,
                                force=force)
                            cases.append([given, [run, why]])
    return cases


def _iso(at: Optional[datetime]) -> Optional[str]:
    return None if at is None else at.isoformat()


# ─── the file ────────────────────────────────────────────────────────────────

def render() -> str:
    from core import pg_derivation as d
    from core.duckdb_constants import KNOWN_SALES_TYPES

    live = _target(_signal(), _rebuilds(), _validation(), _journal(), _utm_parse())
    shadow = _shadow(live)
    shadow["signal"]["read_owed"] = live["signal"]["read_owed"]  # the live signal, read
    shadow["signal"]["built"] = SHADOW_BUILT_SQL
    # Each shadow statement names a shadow table wherever its live one named
    # a live table: no live table it writes is left in any of them.
    for step, table in (("silver", "silver.orders"), ("gold", "gold.daily_revenue")):
        for key in ("clear", "insert", "count"):
            assert SHADOW_TABLES[table] in shadow[step][key], (step, key)
    assert not any(re.search(rf"(?<![\w.]){re.escape(live_name)}(?!\w)", text)
                   for live_name in SHADOW_TABLES for text in _texts(shadow))
    contract = {
        "about": "Generated by tests/rust_k3_derive_contract.py from the job's own steps; "
                 "regenerate with `python tests/rust_k3_derive_contract.py` (CPython 3.14). "
                 "Do not edit.",
        "python": ".".join(map(str, sys.version_info[:2])),
        "layer": d.LAYER,
        "heartbeat_s": d.HEARTBEAT.total_seconds(),
        "floor_env": "KS_PG_SILVER_INTERVAL_S",
        "floor_default_s": 600,
        "runs_kept": d.RUNS_KEPT,
        "first_tick": d.FIRST_TICK,
        "high_water": d.HIGH_WATER,
        "known_sales_types": list(KNOWN_SALES_TYPES),
        "shadow_tables": SHADOW_TABLES,
        "targets": {"live": live, "shadow": shadow},
        "due_cases": _due_cases(),
    }
    head = json.dumps({k: v for k, v in contract.items() if k != "due_cases"},
                      ensure_ascii=False, indent=1)
    cases = ",\n".join(f"  {json.dumps(case)}" for case in contract["due_cases"])
    return f'{head[:-2]},\n "due_cases": [\n{cases}\n ]\n}}\n'


def _texts(value: Any) -> List[str]:
    """Every text in a target, the state rows apart."""
    if isinstance(value, dict):
        return [t for k, v in value.items() if not k.endswith("state_row") for t in _texts(v)]
    return [value] if isinstance(value, str) else []


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    PATH.write_text(render(), encoding="utf-8")
    print(f"wrote {PATH.relative_to(ROOT)}")
