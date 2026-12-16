"""The heavy-job lock held in Postgres too (core/heavy_lock.py), without a
database: the order of its two locks, what each failure gives back, when
Postgres is not asked, and the key. The server's half, two holders taking
turns on one Postgres, is tests/integration/test_heavy_job_lock_pg.py.

Each test names the mutation it kills."""
from __future__ import annotations

import ast
import asyncio
from pathlib import Path
from typing import Any, List

import pytest

from core import heavy_lock
from core.heavy_lock import HeavyJobLock, HeavyLockUnavailable

REPO = Path(__file__).resolve().parents[2]


class _Session:
    """An asyncpg connection as far as the lock uses one."""

    def __init__(self, *, wait: "asyncio.Event | None" = None,
                 fail: "BaseException | None" = None) -> None:
        self.executed: List[Any] = []
        self.terminated = False
        self._wait, self._fail = wait, fail

    async def execute(self, sql: str, *args: Any) -> str:
        self.executed.append((sql, args))
        if self._fail is not None:
            raise self._fail
        if self._wait is not None:
            await self._wait.wait()
        return "SELECT 1"

    def terminate(self) -> None:
        self.terminated = True


@pytest.fixture
def on(monkeypatch):
    monkeypatch.setenv("KS_PG_DSN", "postgresql://nobody@127.0.0.1:9/none")
    monkeypatch.setenv(heavy_lock.SWITCH_ENV, "on")


def _sessions(monkeypatch, *made: Any) -> List[_Session]:
    """`_connect` answering `made` in order (an exception is raised); the
    sessions it handed out."""
    queue, opened = list(made), []

    async def connect():
        given = queue.pop(0)
        if isinstance(given, BaseException):
            raise given
        opened.append(given)
        return given

    monkeypatch.setattr(heavy_lock, "_connect", connect)
    return opened


@pytest.mark.asyncio
async def test_held_in_both_and_released_from_both(on, monkeypatch):
    """Kills: the advisory lock not taken, taken on another key, or left held
    after the release."""
    opened = _sessions(monkeypatch, _Session())
    lock = HeavyJobLock()
    assert await lock.acquire() is True
    assert lock.locked() and lock.held_in_postgres
    assert opened[0].executed == [(heavy_lock.LOCK_SQL, (heavy_lock.HEAVY_LOCK_KEY,))]
    lock.release()
    assert not lock.locked() and not lock.held_in_postgres
    assert opened[0].terminated


@pytest.mark.asyncio
async def test_the_in_process_lock_comes_first(on, monkeypatch):
    """A second holder in web waits on the in-process lock and opens no
    session until the first has released both. Kills: Postgres asked first,
    which would hold a connection per waiting job."""
    opened = _sessions(monkeypatch, _Session(), _Session())
    lock = HeavyJobLock()
    await lock.acquire()
    second = asyncio.ensure_future(lock.acquire())
    await asyncio.sleep(0.05)
    assert not second.done() and len(opened) == 1
    lock.release()
    await asyncio.wait_for(second, 5)
    assert len(opened) == 2 and opened[0].terminated and not opened[1].terminated
    lock.release()
    assert opened[1].terminated and not lock.locked()


@pytest.mark.asyncio
async def test_async_with_holds_both_for_the_block(on, monkeypatch):
    opened = _sessions(monkeypatch, _Session())
    lock = HeavyJobLock()
    async with lock:
        assert lock.held_in_postgres and not opened[0].terminated
    assert opened[0].terminated and not lock.locked()


@pytest.mark.asyncio
async def test_a_connection_that_fails_gives_the_lock_back(on, monkeypatch):
    """Kills: a heavy job run unguarded when Postgres cannot be asked, or the
    in-process lock left taken by the failure, which would stop every heavy
    job in web until a restart."""
    _sessions(monkeypatch, OSError("connection refused"))
    lock = HeavyJobLock()
    with pytest.raises(HeavyLockUnavailable, match="could not be asked of Postgres"):
        await lock.acquire()
    assert not lock.locked()


@pytest.mark.asyncio
async def test_a_refused_lock_closes_its_session(on, monkeypatch):
    session = _Session(fail=RuntimeError("statement timeout"))
    _sessions(monkeypatch, session)
    lock = HeavyJobLock()
    with pytest.raises(HeavyLockUnavailable, match="refused by Postgres"):
        await lock.acquire()
    assert session.terminated and not lock.locked()


@pytest.mark.asyncio
async def test_a_wait_cut_short_gives_both_back(on, monkeypatch):
    """`asyncio.wait_for(lock.acquire(), …)`, as the admin's bounded wait
    does, timing out while another process holds the key. Kills: a session
    left waiting, which would take the key later with nobody to release it,
    or the in-process lock leaked."""
    session = _Session(wait=asyncio.Event())
    _sessions(monkeypatch, session)
    lock = HeavyJobLock()
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(lock.acquire(), 0.05)
    assert session.terminated and not lock.locked()


@pytest.mark.asyncio
@pytest.mark.parametrize("dsn, switch", [(None, "on"), ("postgresql://x@127.0.0.1:9/n", "off"),
                                         ("postgresql://x@127.0.0.1:9/n", "0"),
                                         ("postgresql://x@127.0.0.1:9/n", "false")])
async def test_postgres_is_not_asked_without_a_dsn_or_switched_off(monkeypatch, dsn, switch):
    """The in-process lock alone, as before. Kills: a process without
    Postgres failing every heavy job."""
    if dsn is None:
        monkeypatch.delenv("KS_PG_DSN", raising=False)
    else:
        monkeypatch.setenv("KS_PG_DSN", dsn)
    monkeypatch.setenv(heavy_lock.SWITCH_ENV, switch)
    opened = _sessions(monkeypatch)
    lock = HeavyJobLock()
    async with lock:
        assert lock.locked() and not lock.held_in_postgres
    assert opened == [] and not lock.locked()


@pytest.mark.asyncio
async def test_the_session_is_named_and_checks_its_client(monkeypatch):
    """Kills: a session `pg_stat_activity` cannot name, or one whose backend
    keeps waiting for the key after a cancelled wait closed it, and takes
    the key later with nobody to release it."""
    import asyncpg

    given = {}

    async def connect(dsn, **options):
        given.update(options, dsn=dsn)
        return _Session()

    monkeypatch.setenv("KS_PG_DSN", "postgresql://nobody@127.0.0.1:9/none")
    monkeypatch.setattr(asyncpg, "connect", connect)
    await heavy_lock._connect()
    assert given["dsn"] == "postgresql://nobody@127.0.0.1:9/none"
    assert given["server_settings"] == {
        "application_name": heavy_lock.APPLICATION_NAME,
        "client_connection_check_interval": str(heavy_lock.CLIENT_CHECK_MS)}
    assert given["timeout"] == heavy_lock.CONNECT_TIMEOUT_S


def test_the_scheduler_holds_this_lock():
    from core.scheduler import BackgroundScheduler

    assert isinstance(BackgroundScheduler()._heavy_job_lock, HeavyJobLock)


def _advisory_keys() -> dict:
    """Every `*_KEY` constant under core/ that is an integer: a literal, or
    `int.from_bytes(b"…", "big")`."""
    keys = {}
    for path in sorted((REPO / "core").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if not (isinstance(node, ast.Assign) and len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and node.targets[0].id.endswith("_KEY")):
                continue
            value = node.value
            if isinstance(value, ast.Constant) and isinstance(value.value, int):
                keys[f"{path.name}:{node.targets[0].id}"] = value.value
            elif (isinstance(value, ast.Call) and isinstance(value.func, ast.Attribute)
                  and value.func.attr == "from_bytes" and value.args
                  and isinstance(value.args[0], ast.Constant)):
                keys[f"{path.name}:{node.targets[0].id}"] = int.from_bytes(
                    value.args[0].value, "big")
    return keys


def test_the_key_is_its_own():
    """The bytes `ks:heavy`, a positive bigint, outside K0's job-lease prefix
    and equal to no other key here. Kills: a key shared with another lock,
    which would serialise two unrelated things across processes."""
    from core.job_lease import lease_key

    key = heavy_lock.HEAVY_LOCK_KEY
    assert key == int.from_bytes(b"ks:heavy", "big") and 0 < key < 2 ** 63
    assert key >> 32 != lease_key("any") >> 32
    keys = _advisory_keys()
    assert keys["heavy_lock.py:HEAVY_LOCK_KEY"] == key
    others = {name: value for name, value in keys.items() if name != "heavy_lock.py:HEAVY_LOCK_KEY"}
    assert others and key not in others.values()
