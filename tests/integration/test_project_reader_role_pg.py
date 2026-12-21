"""A project's reader (deploy/ks_project_reader.sql), read as on the migrated
schema: every table `ks_readonly` reads, the customers' and the bank's
included; not one it can write; the limits in force on its own session.

CI makes the login with the script itself, as the superuser, before the
migrations run (.github/workflows/ci.yml), so the tables a migration adds
after the role exists are part of what this reads. That is the property the
membership is for: a reader never sees an older and older subset.
"""
from __future__ import annotations

import os
from urllib.parse import urlsplit

import pytest
import pytest_asyncio

asyncpg = pytest.importorskip("asyncpg")

DSN = os.getenv("KS_PG_DSN")
READER_DSN = os.getenv("KS_PG_READER_DSN")
# Made by CI with deploy/ks_project_reader.sql; tests/unit/test_ci_workflow.py
# holds the workflow to this name.
READER = "ks_ci_read"
PROVISIONED = ("needs a live PostgreSQL provisioned as .github/workflows/ci.yml "
               "provisions it")

pytestmark = pytest.mark.skipif(not DSN, reason="needs a live PostgreSQL at KS_PG_DSN")

SCHEMAS = ("app", "bronze", "gold", "meta", "silver")
WRITES = ("INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER")


@pytest_asyncio.fixture
async def reader():
    if not READER_DSN:
        pytest.skip(PROVISIONED)
    assert urlsplit(READER_DSN).username == READER
    conn = await asyncpg.connect(READER_DSN)
    try:
        yield conn
    finally:
        await conn.close()


async def _tables(conn, role: str, privilege: str) -> set:
    rows = await conn.fetch(
        """
        SELECT format('%I.%I', n.nspname, c.relname)
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY($1::text[]) AND c.relkind IN ('r', 'v', 'm', 'p')
          AND has_table_privilege($2, c.oid, $3)
        """,
        list(SCHEMAS), role, privilege)
    return {r[0] for r in rows}


@pytest.mark.asyncio
async def test_it_reads_everything_ks_readonly_reads(reader):
    mine = await _tables(reader, READER, "SELECT")
    theirs = await _tables(reader, "ks_readonly", "SELECT")
    assert mine == theirs
    # "Everything" in the owner's sense: the people and the money too.
    for table in ("bronze.orders", "bronze.buyers", "bronze.buyer_contacts",
                  "bronze.bank_transactions", "silver.orders", "gold.daily_revenue",
                  "app.dashboard_users", "meta.alembic_version"):
        assert table in mine, table
    assert await reader.fetchval("SELECT count(*) >= 0 FROM bronze.buyers")
    assert await reader.fetchval("SELECT version_num FROM meta.alembic_version")


@pytest.mark.asyncio
async def test_it_can_write_nothing(reader):
    for privilege in WRITES:
        assert await _tables(reader, READER, privilege) == set(), privilege
    with pytest.raises(asyncpg.ReadOnlySQLTransactionError):
        await reader.execute("UPDATE meta.alembic_version SET version_num = version_num")
    # default_transaction_read_only is only a default: a client may ask for a
    # writing transaction, and then the privileges are what refuse it.
    async with reader.transaction():
        await reader.execute("SET TRANSACTION READ WRITE")
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await reader.execute("UPDATE meta.alembic_version SET version_num = version_num")
    with pytest.raises((asyncpg.InsufficientPrivilegeError, asyncpg.ReadOnlySQLTransactionError)):
        await reader.execute("CREATE TEMP TABLE reader_probe (x int)")


@pytest.mark.asyncio
async def test_it_reads_as_itself_and_never_becomes_ks_readonly(reader):
    assert await reader.fetchval("SELECT current_user") == READER
    with pytest.raises(asyncpg.InsufficientPrivilegeError):
        await reader.execute("SET ROLE ks_readonly")


@pytest.mark.asyncio
async def test_the_limits_are_in_force_on_its_session(reader):
    settings = {name: await reader.fetchval(f"SHOW {name}") for name in (
        "statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout",
        "default_transaction_read_only")}
    assert settings == {
        "statement_timeout": "30s",
        "lock_timeout": "1s",
        "idle_in_transaction_session_timeout": "1min",
        "default_transaction_read_only": "on",
    }
    assert await reader.fetchval(
        "SELECT rolconnlimit FROM pg_roles WHERE rolname = $1", READER) == 3
