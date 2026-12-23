"""The scheduler's heavy-job lock, held in Postgres as well as in web.

`BackgroundScheduler._heavy_job_lock` serialises web's heavy jobs. Those are
the minute's order sync, the weekly full sync, training, the 05:15 refresh,
the repairs and the admin levers that write orders. The derivation runs
under it too, because its validation reads an exact row count: "every
orders writer holds `_heavy_job_lock` and so does the run, so nothing lands
in between" (`core/pg_derivation.py`).

It was an `asyncio.Lock`, which holds only inside web's process. Step 4 of
the Rust plan (revision 4) moves jobs to the Rust worker, which is another
process, so the guarantee has to reach that process before any switch.

THE LOCK

Two locks, taken in this order and released in the reverse order:

1. the `asyncio.Lock` it always was, which orders web's own jobs exactly as
   before;
2. a session advisory lock on `HEAVY_LOCK_KEY`: `pg_advisory_lock`, taken on
   a connection opened for this hold, and released by closing that
   connection.

Inside web nothing changes. The in-process lock admits one holder at a time,
so the advisory lock is free whenever web asks for it, unless the Rust worker
runs a job this lock covers: the derivation, once `executor:pg_warehouse_derive`
says rust (К3 step 4). Web's next holder then waits for that run, a few
seconds; the worker never waits for web's (the contract below says why). The
scheduler waits as long as it takes, an admin's request and the boot's sync
(`core.sync_service.BOOT_LOCK_WAIT_S`) for a bounded time.

Closing the connection is what releases the advisory lock. That keeps
`release()` synchronous, as `asyncio.Lock.release` is, so every
`async with` and every `acquire`/`release` pair in the code stays as it was.
A process that dies while holding the lock releases it when its socket
closes.

WHEN POSTGRES IS NOT ASKED

The in-process lock alone applies, as before this module, in two cases:

- the process has no `KS_PG_DSN`;
- `KS_HEAVY_LOCK_IN_POSTGRES` is off/0/false. The test suite sets it off and
  the lock's own tests turn it back on. It must never be off while a job is
  switched to Rust.

When the connection cannot be made, or the wait is cancelled, the
in-process lock is released and the error is raised: the heavy job does not
run this time, and the next tick asks again. A wait cut short closes its
session, but a backend waiting on a lock does not read its socket, so it
would stay queued for the key and take it the moment the holder let go,
with nobody to release it. So the session asks Postgres to check its client
every `CLIENT_CHECK_MS` (`client_connection_check_interval`, Postgres 14 and
later), and the orphaned wait ends within that. Every holder writes Postgres,
so a Postgres it cannot reach would have failed the job anyway, and running
the job unguarded is the one thing this lock exists to prevent.

THE CONTRACT FOR THE OTHER SIDE

- Try `SELECT pg_try_advisory_lock(<HEAVY_LOCK_KEY>)`, the 64-bit integer of
  the bytes `ks:heavy`, on a session of the run's own, never a pooled one, in
  the database web uses. Not granted, the run stands aside and asks again
  later. Never the form that waits: web holds the key while it waits for the
  worker to write a К2 batch (`core/k2_executor.py`), so a worker that waited
  for it would be waiting for itself.
- Hold it for the whole of any job that web's `_heavy_job_lock` would cover,
  and release it (`pg_advisory_unlock`, or the end of the session) right
  after.
- Ask Postgres to end that session once it has stood idle for longer than any
  run (`idle_session_timeout`; the worker's, ten minutes, `ks_core::lease`):
  web waits without a limit, and a process that is frozen rather than dead
  would hold every heavy job of web's, the orders' sync among them, for good.
- Name the session in `application_name`.
- The key is outside K0's job-lease prefix (`0x6b734a4c…`, `core/job_lease.py`)
  and is no other lock's.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any, Literal, Optional

logger = logging.getLogger(__name__)

HEAVY_LOCK_KEY = int.from_bytes(b"ks:heavy", "big")
APPLICATION_NAME = "ks-heavy-job-lock"
LOCK_SQL = "SELECT pg_advisory_lock($1)"
CONNECT_TIMEOUT_S = 10
# How often a session's backend checks that the client is still there while
# it waits for the key: a wait whose session closed ends within this.
CLIENT_CHECK_MS = 1000

SWITCH_ENV = "KS_HEAVY_LOCK_IN_POSTGRES"
_OFF = frozenset({"off", "0", "false"})


class HeavyLockUnavailable(RuntimeError):
    """Postgres could not be asked for the heavy-job lock: the job that wanted
    it does not run this time."""


def in_postgres() -> bool:
    """Whether the lock is held in Postgres too: a DSN, and the switch not
    off."""
    from core.pg import DSN_ENV

    if os.getenv(SWITCH_ENV, "").strip().lower() in _OFF:
        return False
    return bool(os.getenv(DSN_ENV, "").strip())


async def _connect() -> Any:
    import asyncpg

    from core.pg import dsn

    return await asyncpg.connect(dsn(), timeout=CONNECT_TIMEOUT_S, server_settings={
        "application_name": APPLICATION_NAME,
        "client_connection_check_interval": str(CLIENT_CHECK_MS),
    })


async def _hold() -> Any:
    """A session holding `HEAVY_LOCK_KEY`, waited for as long as another
    process holds it. Raises `HeavyLockUnavailable`, or the cancellation."""
    try:
        session = await _connect()
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        raise HeavyLockUnavailable(
            f"the heavy-job lock could not be asked of Postgres: "
            f"{type(exc).__name__}: {exc}") from exc
    try:
        await session.execute(LOCK_SQL, HEAVY_LOCK_KEY)
    except BaseException as exc:
        session.terminate()
        if isinstance(exc, Exception):
            raise HeavyLockUnavailable(
                f"the heavy-job lock was refused by Postgres: "
                f"{type(exc).__name__}: {exc}") from exc
        raise
    return session


class HeavyJobLock(asyncio.Lock):
    """`asyncio.Lock`, and while it is held, `HEAVY_LOCK_KEY` in Postgres."""

    def __init__(self) -> None:
        super().__init__()
        self._session: Optional[Any] = None
        self._since: Optional[float] = None

    async def acquire(self) -> Literal[True]:
        await super().acquire()
        try:
            self._session = await _hold() if in_postgres() else None
        except BaseException:
            super().release()
            raise
        self._since = time.monotonic()
        return True

    def release(self) -> None:
        self._since = None
        session, self._session = self._session, None
        if session is not None:
            # The session's end releases its advisory lock. `terminate`, not
            # `close`: synchronous, as this method must be.
            session.terminate()
        super().release()

    @property
    def held_in_postgres(self) -> bool:
        return self._session is not None

    def held_for(self) -> float:
        """Seconds since a job of this process has had the lock, both halves
        of it: 0 while none has, and while one waits for another process to
        let the key go. What tells a job that holds it for minutes from the
        order sync, which holds it for seconds every minute."""
        return 0.0 if self._since is None else time.monotonic() - self._since
