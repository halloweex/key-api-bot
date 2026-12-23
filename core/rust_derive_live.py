"""`pg_warehouse_derive` run by the Rust worker: what web still does for it (the
Rust plan, revision 4, К3 step 4).

WHO RUNS IT

The row `executor:pg_warehouse_derive` of `meta.chain_watermarks` (К0,
`core/job_lease.py`). While it says `rust`, the worker derives
(`ks_worker::derive`, its live target): it asks the switch every minute, takes
the job's lease and, once a run is due, web's heavy-job lock in Postgres
(`core/heavy_lock.py`), tried and never waited for. It writes what Python's
job writes, by Python's own statements: Silver, Gold, the UTM verdicts and
their log, the signal, the journal, the state rows. With no row, or `python`,
or anything else, Python derives as it always did and nothing here runs.

    docker exec keycrm-web python /app/scripts/job_executor.py set pg_warehouse_derive rust
    docker exec keycrm-web python /app/scripts/job_executor.py set pg_warehouse_derive python

The second is the way back. Both sides write the same tables, so the next tick
is the other's and there is nothing to move. Take it before rolling web or the
worker back to an image from before this module: an older worker never runs the
job, and an older web skips it and pages nothing.

THE GRANTS GO WITH THE SWITCH

The worker's login may not write a live table of the derivation until a
person hands it the job: `LIVE_GRANTS` is run by the command above, in the
transaction that sets the row, as web's own login, which owns the tables. So
there is no revision and no step on the host, the switch never stands without
its grants, and a database nobody switched has none of them. They stay after
the way back: a grant is not a switch, and a run in flight finishes first.

A change that has the live run write another table, or a revision that makes
one of these anew, comes to a job already switched: run the same command again
after the deploy, for it grants every time and leaves the row as it stood, or
grant in the revision. Without it the run fails with "permission denied" and
`warehouse_pg:derive_failed` says so.

THE PAGES STAY WEB'S

`/api/health`, the canary, the integrity twins and the soak report read the
state rows, the journal and the signal, whoever wrote them. The
`warehouse_pg:*` pages were raised by the run itself, and the worker has no
Telegram: so web's own tick, which skips the job, reads what the worker
journalled and raises them, under the same keys and through the same gate
(`watch`):

- a run that failed, or one whose validation did not pass, as Python's run
  raises them, once a row;
- a signal web cannot read, as web's own tick counts it;
- `warehouse_pg:worker_silent`: a run is due and the worker has not made it
  for `SILENT_TICKS` minutes. Python's own job had no such state, since the
  process that is late was the process that pages. The derived tables' age
  says the same only after ninety minutes. It stands until a run is made: the
  worker's last good one, said again by a web that has just started, clears
  nothing while the next is due.

A run that failed and could not write its journal row either is paged later,
as `worker_silent`: the journal is all this reads.

A FORCED REFRESH

`POST /api/warehouse/refresh` and `/rebuild-silver` answer 409 while the job is
the worker's, naming `FORCE`: the same run, past its floor, made by the worker.
Where it could not run (the worker's own run or a job of web's is in the way)
it exits 3 and says to ask again.
"""
from __future__ import annotations

import html
import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Optional, Sequence, Tuple

from core import job_lease

logger = logging.getLogger(__name__)

JOB = "pg_warehouse_derive"
WORKER = "ks_rust_worker"
FORCE = "docker exec ks-rust-worker ks-worker derive --target live --force"

# ─── The switch's grants ─────────────────────────────────────────────────────

# What the live run writes, each table's privileges exactly what its
# statements do. What it only reads, revision 0049 and the login's own script
# granted. `tests/unit/test_rust_worker_role.py` holds these to the statements
# in `rust/contract/derive.json`.
LIVE_GRANTS: Tuple[str, ...] = (
    # Rebuilt whole: cleared and inserted, never updated.
    f"GRANT SELECT, INSERT, DELETE ON silver.orders TO {WORKER}",
    f"GRANT SELECT, INSERT, DELETE ON gold.daily_revenue TO {WORKER}",
    # Upserted by the parse. Only a full parse deletes, and that is Python's.
    f"GRANT SELECT, INSERT, UPDATE ON silver.order_utm TO {WORKER}",
    # A row a run, and the bound's delete.
    f"GRANT SELECT, INSERT, DELETE ON meta.derivation_runs TO {WORKER}",
    # Settled by the run.
    f"GRANT SELECT, UPDATE ON meta.derivation_signal TO {WORKER}",
    # Appended to by the capture.
    f"GRANT SELECT, INSERT ON app.order_channel_verdicts TO {WORKER}",
    f"GRANT USAGE ON SEQUENCE app.order_channel_verdicts_id_seq TO {WORKER}",
)


async def refusal(conn) -> Optional[str]:
    """Why the job cannot be handed to the worker from here, or None. Each is
    a state in which two processes would derive, or write what is being
    derived, at once — or nobody would."""
    from core import heavy_lock

    if not job_lease.leases_on():
        return (f"{job_lease.LEASES_ENV} is off here: web reads no switch and would "
                "derive beside the worker")
    if not heavy_lock.in_postgres():
        return (f"{heavy_lock.SWITCH_ENV} is off here: web's order writers would not be "
                "held apart from the worker's derivation")
    if not await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", WORKER):
        return (f"the login {WORKER} does not exist in this database "
                "(deploy/rust/ks_rust_worker.sql)")
    return None


async def grant(conn) -> None:
    """`LIVE_GRANTS`, in the caller's transaction: the switch's."""
    for statement in LIVE_GRANTS:
        await conn.execute(statement)


# ─── The pages ───────────────────────────────────────────────────────────────

# Minutes, one tick each: past the floor's own minute, a worker being replaced
# by a deploy and the daily ClickHouse comparison's hold of the lease, and
# more than an hour before the derived tables' age says anything.
SILENT_TICKS = 15
# A hold of web's heavy-job lock older than this is a long job of web's own
# (the Sunday full sync, a training, the 05:15 refresh), which the worker is
# right to stand aside for. The minute's order sync holds it for seconds, and
# at the very moment of this tick, so whether it is held says nothing.
LONG_HOLD_S = 60.0

_LAST_RUN_SQL = """
SELECT id, started_at, error, validation
FROM meta.derivation_runs WHERE layer = $1 ORDER BY id DESC LIMIT 1
"""
_SWITCHED_AT_SQL = "SELECT updated_at FROM meta.chain_watermarks WHERE key = $1"


@dataclass
class Watch:
    """What web remembers between two ticks."""
    judged: Optional[int] = None    # the last journal row whose verdict was said
    due_ticks: int = 0              # ticks in a row on which a run was due


_WATCH = Watch()


async def watch(scheduler: Any, memory: Optional[Watch] = None) -> None:
    """One tick of web's while the job is the worker's. Never raises, a
    cancellation apart."""
    try:
        await _watch(scheduler, _WATCH if memory is None else memory)
    except Exception as e:  # noqa: BLE001 — a page must not break the tick
        logger.error("The worker's derivation could not be watched: %s", e, exc_info=True)


async def _watch(scheduler: Any, memory: Watch) -> None:
    from core import pg_derivation as derivation
    # Imported here for its `RULE_LOADED_AT`, which the row-values twin judges
    # a rebuild made elsewhere by: a minute after the start, not at the first
    # integrity run (`pg_warehouse_dq._read_row_values`).
    from core import pg_silver  # noqa: F401
    from core.pg import get_pool, require_revision

    async def read():
        pool = await get_pool()
        await require_revision()
        async with pool.acquire() as conn:
            requested, built, built_at = await derivation.read_owed(conn)
            attempt = await derivation.last_attempt_at(conn)
            run = await conn.fetchrow(_LAST_RUN_SQL, derivation.LAYER)
            switched = await conn.fetchval(_SWITCHED_AT_SQL, job_lease.switch_key(JOB))
        return requested, built, built_at, attempt, run, switched

    try:
        floor = timedelta(seconds=int(os.getenv("KS_PG_SILVER_INTERVAL_S", "600")))
        requested, built, built_at, attempt, run, switched = await derivation.read_bounded(read)
    except Exception as e:  # noqa: BLE001 — counted and paged, as the job's own read is
        logger.error("Postgres derivation could not read its signal: %s", e, exc_info=True)
        await scheduler._pg_signal_unreadable(e)
        return
    await scheduler._pg_signal_read()

    due, _why = derivation.due(
        requested=requested, built=built, built_at=built_at, last_attempt=attempt,
        now=datetime.now(timezone.utc), floor=floor, first_tick=False)
    # Only a run of the worker's own: Python's last one, before the switch,
    # said its verdict itself. A web that has just started says the last one
    # again, and that one, however good, is not the run that is late.
    if (run is not None and run["id"] != memory.judged
            and switched is not None and run["started_at"] >= switched):
        memory.judged = run["id"]
        await _say(scheduler, run,
                   standing=["warehouse_pg:worker_silent"] if due else [])
    if not due:
        memory.due_ticks = 0
    elif scheduler._heavy_job_lock.held_for() < LONG_HOLD_S:
        memory.due_ticks += 1
    if memory.due_ticks >= SILENT_TICKS:
        await scheduler._pg_derivation_alert(
            f"Postgres derivation: due for {memory.due_ticks} minutes, and the Rust worker "
            "has not run it\n"
            "→ docker logs ks-rust-worker says why, docker restart ks-rust-worker frees a "
            f"stuck run; job_executor.py set {JOB} python takes the job back",
            key="warehouse_pg:worker_silent")


async def _say(scheduler: Any, run: Mapping[str, Any], standing: Sequence[str]) -> None:
    """The pages one journalled run owes, as Python's run raises its own;
    `standing` are the group's conditions this run does not clear."""
    if run["error"] is None:
        await scheduler._pg_derivation_verdict(json.loads(run["validation"]), standing)
        return
    stage, _, said = str(run["error"]).partition(": ")
    said = " ".join(said.split())
    if len(said) > 120:
        said = said[:120] + "…"
    await scheduler._pg_derivation_alert(
        f"Postgres derivation: failed at {html.escape(stage)} in the Rust worker — "
        f"{html.escape(said)}\n"
        f"→ The rebuild stays owed; read docker logs ks-rust-worker, then {FORCE}",
        key="warehouse_pg:derive_failed")


def forced_here(decision: job_lease.NotRunHere) -> str:
    """The lever a forced refresh names when web may not run the job: the
    worker's own, while the job is the worker's."""
    return f". Force it in the worker: {FORCE}" if (
        decision.reason == job_lease.EXECUTED_BY_RUST) else ""
