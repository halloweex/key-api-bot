#!/usr/bin/env python3
"""Who executes a scheduler job: show every switch, or set one.

K0 of the Rust plan (`core/job_lease.py`): a job runs in Python unless its
switch — the row `executor:<job_id>` of `meta.chain_watermarks` — says
exactly `rust`. This script is the switch's one writer. A change takes
effect at the job's next tick in both processes; nothing is deployed or
restarted. Every run of the job, in either process, also takes the job's
lease, so a run still in flight finishes before the other side starts one.

Usage, inside the web container (it has the DSN):

    docker exec keycrm-web python /app/scripts/job_executor.py show
    docker exec keycrm-web python /app/scripts/job_executor.py set pg_warehouse_derive rust
    docker exec keycrm-web python /app/scripts/job_executor.py set pg_warehouse_derive python

`show` lists every job the scheduler registers, and those only the Rust
worker runs: who executes it, the switch's value and since when, its lease key
and who holds the lease now. `set` refuses a job on neither list and any
executor but `python` or `rust`; `python` is the way back, and the row is kept
so that `updated_at` says when it was taken. Setting what the row already says
leaves it alone, that time with it.

`ch_sync` has no way back here: Python's ship into ClickHouse was deleted in
К1's last step, so `set ch_sync python` is refused (`WORKER_ONLY`). Its row
stays, because the worker ships only while it says rust.

`set pg_warehouse_derive rust` also grants the worker's login its writes on
the tables the derivation writes, in the switch's own transaction
(`core/rust_derive_live.py`): until a person switches the job, the worker may
not write them. Run again it grants again and changes nothing else, which is
how a later change of the grants reaches a job already switched. It is refused
where the two processes would not be held apart: `KS_JOB_LEASES` or
`KS_HEAVY_LOCK_IN_POSTGRES` off, or no such login.

К2's landings are listed beside the jobs, `k2:<landing>`, and have no way
back here: the Rust worker is their one writer since К2 step 5c, so `set
k2:<landing> python` is refused (`core/k2_executor.py`, "THE SWITCH'S ROW, AND
THE WAY BACK"). `set k2:<landing> rust` is for a database nobody has loaded:
the worker refuses a landing until its row says so and its chain's owner rows
stand, and this does both. Run again it changes nothing.

Exit 0 done, 2 refused, 1 Postgres could not be asked.
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path
from typing import List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core import job_lease  # noqa: E402 — after the path above

# The jobs Python has no body of any more, with the last web image that had
# one. No scheduler registers them; the Rust worker runs them by their row.
WORKER_ONLY = {"ch_sync": "keycrm-web:3.0.426"}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="job_executor.py",
        description="Who executes a scheduler job: Python (default) or Rust.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("show", help="every job, its executor and its lease")
    setter = commands.add_parser("set", help="hand one job to python or rust")
    setter.add_argument("job_id")
    setter.add_argument("executor", help="python or rust")
    return parser


async def _holder(conn, key: int) -> str:
    row = await conn.fetchrow(job_lease.HOLDER_SQL, key >> 32, key & 0xFFFFFFFF)
    if row is None:
        return "-"
    return f"pid {row['pid']} ({row['application_name'] or 'no application_name'})"


async def _show(conn, jobs: List[str]) -> int:
    rows = await conn.fetch(job_lease.READ_ALL_SWITCHES_SQL, job_lease.SWITCH_PREFIX)
    switches = {r["key"][len(job_lease.SWITCH_PREFIX):]: r for r in rows}
    print(f"{'job':<26} {'executor':<8} {'switch':<8} {'since':<26} "
          f"{'lease key':<20} held by")
    for job_id in jobs:
        row = switches.get(job_id)
        value = row["value"] if row is not None else None
        since = row["updated_at"].isoformat(timespec="seconds") if row is not None else "-"
        key = job_lease.lease_key(job_id)
        print(f"{job_id:<26} {job_lease.executor_of(value):<8} "
              f"{value if value is not None else '-':<8} {since:<26} "
              f"{key:<20} {await _holder(conn, key)}")
    for name in sorted(set(switches) - set(jobs)):
        print(f"warning: {job_lease.switch_key(name)} names no job the scheduler "
              f"registers and none of the worker's; it switches nothing", file=sys.stderr)
    return 0


def _refusal(jobs: List[str], job_id: str, executor: str) -> Optional[str]:
    if job_id not in jobs:
        return (f"{job_id!r} is not a job the scheduler registers or the worker "
                f"runs; one of: {', '.join(jobs)}")
    if executor not in job_lease.EXECUTORS:
        return (f"executor {executor!r} is neither "
                f"{job_lease.PYTHON!r} nor {job_lease.RUST!r}")
    if job_id.startswith("k2:") and executor == job_lease.PYTHON:
        return (f"Python has no writer of {job_id[len('k2:'):]} left (К2 step 5c), so a "
                "row saying python would only have the worker refuse every batch. The way "
                "back is a web image from before step 5c, and its own job_executor.py")
    if job_id in WORKER_ONLY and executor == job_lease.PYTHON:
        return (f"Python has no {job_id} left (К1's last step), so a row saying python "
                "would only stop the worker, and nothing would ship ClickHouse's copy. The "
                f"way back is a web image from before that step, {WORKER_ONLY[job_id]} the "
                "last that is certain to have it, and its own job_executor.py")
    return None


async def _claim(conn, landing: str) -> None:
    """The owner rows of the landing's chain, and its marker file, as the
    chain's first write in Python took them (`core.chain_latch`): what the
    worker checks and may not write. Where they stand, nothing changes."""
    from core import chain_latch, write_chains

    chain = write_chains.LANDING_CHAINS[landing]
    stamp = chain_latch.latch(chain.CHAIN, chain.WRITE_ENV)
    await chain_latch.claim(conn, chain.CHAIN_TABLES, stamp)


async def run(argv: List[str]) -> int:
    args = _parser().parse_args(argv)
    from core.scheduler import registered_job_ids

    from core import k2_executor, k2_journal, rust_derive_live

    # К2's writers switch per landing, by the same rows (core.k2_executor).
    k2 = [k2_executor.switch_name(landing) for landing in k2_journal.LANDINGS]
    jobs = [*await registered_job_ids(), *WORKER_ONLY, *k2]
    if args.command == "set":
        refused = _refusal(jobs, args.job_id, args.executor)
        if refused is not None:
            print(f"refused: {refused}", file=sys.stderr)
            return 2

    import asyncpg

    from core.pg import dsn

    try:
        conn = await asyncpg.connect(dsn(), timeout=10)
    except Exception as exc:  # noqa: BLE001 — said, and the exit code is 1
        print(f"Postgres could not be asked: {type(exc).__name__}: {exc}",
              file=sys.stderr)
        return 1
    try:
        if args.command == "show":
            return await _show(conn, jobs)
        if args.job_id in k2:
            landing = args.job_id[len("k2:"):]
            async with conn.transaction():
                await _claim(conn, landing)
                before = await job_lease.set_executor(conn, args.job_id, args.executor)
            print(f"{job_lease.switch_key(args.job_id)}: {before!r} -> "
                  f"{args.executor!r}, its chain's owner rows in place. The worker "
                  f"writes the {landing} batches from the next one.")
            return 0
        derivation = (args.job_id == rust_derive_live.JOB
                      and args.executor == job_lease.RUST)
        refused = await rust_derive_live.refusal(conn) if derivation else None
        if refused is not None:
            print(f"refused: {refused}", file=sys.stderr)
            return 2
        async with conn.transaction():
            if derivation:
                await rust_derive_live.grant(conn)
            before = await job_lease.set_executor(conn, args.job_id, args.executor)
        granted = (" The worker's login may write the derivation's tables from now on."
                   if derivation else "")
        if before == args.executor:
            print(f"{job_lease.switch_key(args.job_id)}: {before!r} already, and since "
                  f"when is left as it was.{granted}")
            return 0
        print(f"{job_lease.switch_key(args.job_id)}: {before!r} -> "
              f"{args.executor!r}. {args.job_id} is executed by "
              f"{job_lease.executor_of(args.executor)} from its next tick; a run "
              f"in flight finishes first, holding the lease "
              f"{job_lease.lease_key(args.job_id)}.{granted}")
        return 0
    finally:
        await conn.close()


def main(argv: Optional[List[str]] = None) -> int:
    return asyncio.run(run(sys.argv[1:] if argv is None else argv))


if __name__ == "__main__":
    sys.exit(main())
